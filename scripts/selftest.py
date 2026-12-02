"""端到端自测：本地拉起主/备镜像和代理，逐条验证代理语义。

用法：.venv/bin/python scripts/selftest.py
覆盖：
  T1 正常走主路、不补发
  T2 主路慢 -> 超窗口补发 -> 走备路
  T3 主路 503 报错 -> 立即补发 -> 走备路
  T4 主路正文截断 -> 不算成功 -> 走备路
  T5 两路只回响应头正文挂起 -> 总时限 504
  T6 两路截断 -> 504
  T7 备路限额：并发 3 个请求，在途上限 2、第 3 个排队，结束后名额释放
  T8 客户端已拿主路结果后，备路名额仍占用到本地回源结束才释放
  T9 名额用完时主路照常工作
"""
from __future__ import annotations

import asyncio
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TOTAL_TIMEOUT = 3.0
PRIMARY_WAIT = 1.0
MAX_INFLIGHT = 2


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Harness:
    def __init__(self) -> None:
        self.p_primary = free_port()
        self.p_backup = free_port()
        self.p_proxy = free_port()
        self.procs: list[subprocess.Popen] = []
        self.logs: list[tuple[str, Path]] = []
        self.tmp = Path("/tmp/proxy-selftest")
        self.tmp.mkdir(exist_ok=True)

    def _spawn(self, name: str, env: dict, port: int, app: str) -> None:
        log = self.tmp / f"{name}.log"
        fh = log.open("w")
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", app,
             "--host", "127.0.0.1", "--port", str(port)],
            cwd=ROOT, env={**__import__("os").environ, **env},
            stdout=fh, stderr=subprocess.STDOUT,
        )
        self.procs.append(proc)
        self.logs.append((name, log))

    def start(self) -> None:
        self._spawn("primary", {
            "MIRROR_ROLE": "primary", "SERVICE_NAME": "primary-mirror",
        }, self.p_primary, "mirror.app:app")
        self._spawn("backup", {
            "MIRROR_ROLE": "backup", "SERVICE_NAME": "backup-mirror",
        }, self.p_backup, "mirror.app:app")
        self._spawn("proxy", {
            "PRIMARY_URL": f"http://127.0.0.1:{self.p_primary}",
            "BACKUP_URL": f"http://127.0.0.1:{self.p_backup}",
            "PROXY_TOTAL_TIMEOUT": str(TOTAL_TIMEOUT),
            "PROXY_PRIMARY_WAIT": str(PRIMARY_WAIT),
            "PROXY_BACKUP_MAX_INFLIGHT": str(MAX_INFLIGHT),
        }, self.p_proxy, "proxy.app:app")
        self._wait_health(f"http://127.0.0.1:{self.p_primary}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_backup}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_proxy}/health")

    @staticmethod
    def _wait_health(url: str, timeout: float = 15.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                r = httpx.get(url, timeout=1.0)
                if r.status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"service not healthy: {url}")

    def stop(self) -> None:
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()

    def dump_logs(self) -> None:
        for name, log in self.logs:
            print(f"----- {name} log ({log}) -----")
            print(log.read_text()[-2000:])


RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, cond, detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


async def main() -> int:
    h = Harness()
    try:
        h.start()
        base = f"http://127.0.0.1:{h.p_proxy}"
        async with httpx.AsyncClient(base_url=base, timeout=12.0) as c:
            # T1 正常走主路
            t0 = time.time()
            r = await c.get("/devices/dev-1001")
            el = time.time() - t0
            check("T1 正常请求 200 且走主路",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary"
                  and r.json().get("mirror") == "primary"
                  and "last_heartbeat" in r.json() and "online" in r.json(),
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')} elapsed={el:.2f}s")

            # T2 主路慢到超过总时限（必败）-> 超窗口补发备路 -> 走备路
            t0 = time.time()
            r = await c.get("/devices/dev-1002", params={
                "primary_delay": 5,
                "backup_delay": 0,       # 备路参数显式给出，角色隔离下不继承主路参数
            })
            el = time.time() - t0
            check("T2 主路超时未收完 -> 超窗口补发并走备路",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup"
                  and r.json().get("mirror") == "backup"
                  and PRIMARY_WAIT - 0.2 < el < TOTAL_TIMEOUT,
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')} elapsed={el:.2f}s")

            # T3 主路 503
            r = await c.get("/devices/dev-1003", params={"primary_status": 503})
            check("T3 主路报错 -> 补发备路成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")

            # T4 主路截断
            r = await c.get("/devices/dev-1004", params={"primary_truncate": 1})
            check("T4 主路正文截断 -> 补发备路成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "backup",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")

            # T5 两路 hang（只回响应头）
            t0 = time.time()
            r = await c.get("/devices/dev-1005",
                            params={"primary_hang": 5, "backup_hang": 5})
            el = time.time() - t0
            check("T5 响应头先到正文挂起 -> 总时限 504",
                  r.status_code == 504
                  and TOTAL_TIMEOUT - 0.3 < el < TOTAL_TIMEOUT + 0.8,
                  f"code={r.status_code} elapsed={el:.2f}s")

            # T6 两路截断（注意通用 truncate 会同时作用于两路）
            t0 = time.time()
            r = await c.get("/devices/dev-1006", params={"truncate": 1})
            el = time.time() - t0
            # 两路都确定失败时立即 504，不必空等到总时限
            check("T6 两路截断/不完整 -> 504",
                  r.status_code == 504 and el < TOTAL_TIMEOUT + 0.8,
                  f"code={r.status_code} elapsed={el:.2f}s")

            # T7 限额：并发 3 个主路慢请求；备路补发后较快收完
            # （用角色前缀参数，避免通用参数串扰）
            saw_inflight_limit = False
            saw_waiting = False

            async def one(i: int) -> httpx.Response:
                return await c.get(f"/devices/dev-lim-{i}", params={
                    "primary_delay": 2.5, "backup_delay": 0.7,
                })

            tasks = [asyncio.create_task(one(i)) for i in range(3)]
            for _ in range(40):
                await asyncio.sleep(0.08)
                s = (await c.get("/health")).json()["backup_limiter"]
                if s["inflight"] == MAX_INFLIGHT:
                    saw_inflight_limit = True
                if s["waiting"] >= 1:
                    saw_waiting = True
            rs = await asyncio.gather(*tasks)
            check("T7a 并发 3 请求全部成功",
                  all(x.status_code == 200 for x in rs),
                  f"codes={[x.status_code for x in rs]}")
            check("T7b 备路在途达到上限 2", saw_inflight_limit)
            check("T7c 第 3 个补发请求排队等名额", saw_waiting)
            await asyncio.sleep(0.3)
            s = (await c.get("/health")).json()["backup_limiter"]
            check("T7d 回源结束后名额全部释放",
                  s["inflight"] == 0 and s["waiting"] == 0, str(s))

            # T8 主路先返回后，备路名额仍占用（角色前缀参数，互不串扰）
            async def t8() -> httpx.Response:
                return await c.get("/devices/dev-t8", params={
                    "primary_delay": 1.3,   # 主路 1.3s 收完
                    "backup_hang": 5,       # 备路补发后正文挂起，名额长期占用
                })
            task = asyncio.create_task(t8())
            # 主路约 1.3s 返回后立刻采样；多次轮询避免采样点晚于备路被取消
            s_held = None
            while not task.done():
                await asyncio.sleep(0.03)
                s = (await c.get("/health")).json()["backup_limiter"]
                if s["inflight"] >= 1:
                    s_held = s
            r = task.result()
            if s_held is None:
                s_held = (await c.get("/health")).json()["backup_limiter"]
            check("T8a 客户端拿到主路结果",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary",
                  f"upstream={r.headers.get('x-upstream')}")
            check("T8b 主路返回后备路名额仍占用（回源未结束不释放）",
                  s_held["inflight"] == 1, str(s_held))
            # 备路 hang 到总时限被取消后才释放
            await asyncio.sleep(2.2)
            s_rel = (await c.get("/health")).json()["backup_limiter"]
            check("T8c 备路本地回源结束（超时取消）后名额释放",
                  s_rel["inflight"] == 0, str(s_rel))

            # T9 名额用完时主路照常
            async def hold(i: int) -> httpx.Response:
                return await c.get(f"/devices/dev-hold-{i}", params={
                    "primary_delay": 4, "backup_hang": 4,
                })
            holds = [asyncio.create_task(hold(i)) for i in range(2)]
            await asyncio.sleep(1.3)
            s_full = (await c.get("/health")).json()["backup_limiter"]
            r = await c.get("/devices/dev-1007")
            check("T9a 备路名额被占满", s_full["inflight"] == 2, str(s_full))
            check("T9b 名额耗尽不影响主路，正常请求秒回成功",
                  r.status_code == 200
                  and r.headers.get("x-upstream") == "primary",
                  f"code={r.status_code} upstream={r.headers.get('x-upstream')}")
            hres = await asyncio.gather(*holds)
            check("T9c 占名额请求最终 504",
                  all(x.status_code == 504 for x in hres),
                  f"codes={[x.status_code for x in hres]}")

            # 轨迹检查
            tr = (await c.get("/_internal/traces")).json()
            reasons = {
                (t.get("backup") or {}).get("reason")
                for t in tr["traces"] if t.get("backup")
            }
            check("T10 轨迹记录补发原因",
                  "primary_wait_exceeded" in reasons
                  and "primary_error" in reasons, str(sorted(x for x in reasons if x)))

    except Exception as exc:  # noqa: BLE001
        check("harness", False, f"异常: {type(exc).__name__}: {exc}")
        h.dump_logs()
    finally:
        h.stop()

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n共 {len(RESULTS)} 项，失败 {len(failed)} 项")
    if failed:
        print("失败项:", failed)
        return 1
    print("全部通过 ✔")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
