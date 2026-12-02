"""运维按时率 API（/ops/on-time）端到端自测。

用法：.venv/bin/python scripts/ops_selftest.py

自动拉起主/备镜像和代理（随机本地端口），逐条验证需求口径：
  U0  纯函数：时间/目标参数解析、三态判定、记录分类
  U1  参数校验（缺参/坏时间/倒置窗口/坏 target -> 400）
  U2  空窗 -> no_traffic
  U3  窗口早于本次启动 -> coverage_insufficient / before_startup
  U4  窗口超出 5 分钟保留 -> coverage_insufficient / outside_retention
  U5  正常快请求 -> 1.5s 内发完 200 -> on_time，target=1.0 达标
  U6  两路 hang：慢请求仍在途（1.8s，已过 1.5s SLA）即判 missed，
      不必等 3s 的 504；结束后仍 missed（failed_status）
  U7  迟到的 200（generic delay=2.0，约 2.0s 才发完）-> missed(late_200)，
      在途过 SLA 时先按 deadline_breached 计失约
  U8  0.7s 回包：0.25s 时查询 -> pending；完成后 -> on_time
  U9  判定三态之"待定"：4 笔按时 + 1 笔在途待定，target=0.9 -> pending；
      待定那笔按时完成后 -> met
  U10 路径过滤：只有 GET /devices/{id} 计数，/health、/ops/*、404 不计数
  U11 并发 3 个 hang：在途 1.8s 查询 -> 3 missed，verdict=breached 且 alarm=true
  U12 别名路径 /_internal/on-time 与 ISO8601 时间参数、百分数 target
  U13 保留期：另起一个 PROXY_OPS_RETENTION_SECONDS=2 的代理，
      旧记录过期后窗口报 outside_retention 且记录被清理
"""
from __future__ import annotations

import asyncio
import math
import os
import socket
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from proxy import ops  # noqa: E402

TOTAL_TIMEOUT = 3.0
PRIMARY_WAIT = 1.0
MAX_INFLIGHT = 2
SLA = 1.5


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Harness:
    def __init__(self) -> None:
        self.p_primary = free_port()
        self.p_backup = free_port()
        self.p_proxy = free_port()
        self.p_proxy_ret = free_port()
        self.procs: list[subprocess.Popen] = []
        self.logs: list[tuple[str, Path]] = []
        self.tmp = Path("/tmp/proxy-ops-selftest")
        self.tmp.mkdir(exist_ok=True)

    def _spawn(self, name: str, env: dict, port: int, app: str) -> None:
        log = self.tmp / f"{name}.log"
        fh = log.open("w")
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", app,
             "--host", "127.0.0.1", "--port", str(port)],
            cwd=ROOT, env={**os.environ, **env},
            stdout=fh, stderr=subprocess.STDOUT,
        )
        self.procs.append(proc)
        self.logs.append((name, log))

    def start(self) -> None:
        self._spawn("ops-primary", {
            "MIRROR_ROLE": "primary", "SERVICE_NAME": "primary-mirror",
        }, self.p_primary, "mirror.app:app")
        self._spawn("ops-backup", {
            "MIRROR_ROLE": "backup", "SERVICE_NAME": "backup-mirror",
        }, self.p_backup, "mirror.app:app")
        proxy_env = {
            "PRIMARY_URL": f"http://127.0.0.1:{self.p_primary}",
            "BACKUP_URL": f"http://127.0.0.1:{self.p_backup}",
            "PROXY_TOTAL_TIMEOUT": str(TOTAL_TIMEOUT),
            "PROXY_PRIMARY_WAIT": str(PRIMARY_WAIT),
            "PROXY_BACKUP_MAX_INFLIGHT": str(MAX_INFLIGHT),
        }
        self._spawn("ops-proxy", proxy_env, self.p_proxy, "proxy.app:app")
        # 短保留期代理：专门验证 5 分钟保留逻辑（用 2s 加速）
        self._spawn("ops-proxy-retention", {
            **proxy_env,
            "PROXY_OPS_RETENTION_SECONDS": "2",
        }, self.p_proxy_ret, "proxy.app:app")
        self._wait_health(f"http://127.0.0.1:{self.p_primary}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_backup}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_proxy}/health")
        self._wait_health(f"http://127.0.0.1:{self.p_proxy_ret}/health")

    @staticmethod
    def _wait_health(url: str, timeout: float = 20.0) -> None:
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
            print(log.read_text()[-1500:])


RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, cond, detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


async def fresh_window(span: int = 120) -> tuple[int, int]:
    """等到下一个整秒边界后再返回 [S, S+span)。

    每个场景使用互不重叠的整数秒窗口，保证聚合计数恰好等于本场景发出的请求，
    不会把前序场景的记录算进来。
    """
    s = int(time.time()) + 1
    await asyncio.sleep(max(0.0, s - time.time()) + 0.05)
    return s, s + span


async def get_ops(c: httpx.AsyncClient, s: int, e: int,
                  target: str | None = "0.9", path: str = "/ops/on-time") -> httpx.Response:
    params: dict[str, str] = {"start": str(s), "end": str(e)}
    if target is not None:
        params["target"] = target
    return await c.get(path, params=params)


def unit_checks() -> None:
    # 时间参数解析
    check("U0a epoch 整秒解析",
          ops.parse_window_second("1796190000", "start") == 1796190000)
    from datetime import datetime, timezone
    expected = int(datetime(2026, 12, 2, 5, 40, 0, tzinfo=timezone.utc).timestamp())
    check("U0b ISO8601 Z 解析为同一 epoch",
          ops.parse_window_second("2026-12-02T05:40:00Z", "start") == expected,
          f"expected={expected}")
    try:
        ops.parse_window_second("not-a-time", "start")
        check("U0c 坏时间抛 OpsParamError", False)
    except ops.OpsParamError:
        check("U0c 坏时间抛 OpsParamError", True)

    # target 解析
    check("U0d target 小数", ops.parse_target("0.9") == Decimal("0.9"))
    check("U0e target 百分数 90", ops.parse_target("90") == Decimal("0.9"))
    check("U0f target 带百分号", ops.parse_target("95%") == Decimal("0.95"))
    check("U0g target 缺省 0.95", ops.parse_target(None) == Decimal("0.95"))
    for bad in ("abc", "0", "-0.1", "200", "1.5x"):
        try:
            ops.parse_target(bad)
            check(f"U0h target 非法值 {bad!r} 被拒", False)
        except ops.OpsParamError:
            check(f"U0h target 非法值 {bad!r} 被拒", True)

    # 判定纯函数
    check("U0i 9/10@0.9 -> met",
          ops.decide_verdict(10, 9, 0, Decimal("0.9"))[0] == "met")
    check("U0j 8 按时 +1 待定@0.9 -> pending（待定全按时才够）",
          ops.decide_verdict(10, 8, 1, Decimal("0.9"))[0] == "pending")
    check("U0k 8 按时无待定@0.9 -> breached + alarm",
          ops.decide_verdict(10, 8, 0, Decimal("0.9")) == ("breached", "失约", True))
    check("U0l 3/6+1 待定@0.9 -> breached（4<5.4）",
          ops.decide_verdict(6, 3, 1, Decimal("0.9"))[0] == "breached")
    check("U0m 空窗 -> no_traffic",
          ops.decide_verdict(0, 0, 0, Decimal("0.9"))[0] == "no_traffic")
    # 边界：恰好达标（Decimal 精确比较，不受浮点误差影响）
    check("U0n 19/20@0.95 恰好达标 -> met",
          ops.decide_verdict(20, 19, 0, Decimal("0.95"))[0] == "met")

    # 记录分类核心（合成记录，不依赖网络/等待）
    r = ops.OpsRecorder(on_time_seconds=1.5, retention_seconds=300.0)

    def rec_with(latency_s: float | None, status: int | None, age_s: float) -> ops.RequestRecord:
        rec = r.begin(method="GET", path="/devices/x", device_id="x")
        rec.accepted_mono = time.monotonic() - age_s
        rec.accepted_wall = time.time() - age_s
        rec.status = status
        if latency_s is not None:
            rec.sent_mono = rec.accepted_mono + latency_s
            rec.sent_wall = rec.accepted_wall + latency_s
            rec.send_completed = True
        return rec

    b, reason = r.classify(rec_with(1.0, 200, 1.0))
    check("U0o 1.0s 发完 200 -> on_time", (b, reason) == ("on_time", "on_time"), str((b, reason)))
    b, reason = r.classify(rec_with(2.0, 200, 2.0))
    check("U0p 2.0s 才发完 200（迟到）-> missed/late_200",
          (b, reason) == ("missed", "late_200"), str((b, reason)))
    b, reason = r.classify(rec_with(0.2, 504, 0.2))
    check("U0q 已发完 504 -> missed/failed_status",
          (b, reason) == ("missed", "failed_status"), str((b, reason)))
    b, reason = r.classify(rec_with(None, None, 2.0))
    check("U0r 在途 2.0s 已过 SLA -> missed/deadline_breached",
          (b, reason) == ("missed", "deadline_breached"), str((b, reason)))
    b, reason = r.classify(rec_with(None, None, 0.4))
    check("U0s 在途 0.4s 未过 SLA -> pending",
          (b, reason) == ("pending", "pending"), str((b, reason)))

    # 保留清理
    rr = ops.OpsRecorder(on_time_seconds=1.5, retention_seconds=0.2)
    old = rr.begin(method="GET", path="/devices/old", device_id="old")
    old.accepted_wall = time.time() - 10
    new = rr.begin(method="GET", path="/devices/new", device_id="new")
    removed = rr.prune()
    check("U0t prune 只删过期记录", removed == 1 and len(rr._records) == 1
          and rr._records[0] is new, f"removed={removed} left={len(rr._records)}")


async def main() -> int:
    unit_checks()
    h = Harness()
    try:
        h.start()
        base = f"http://127.0.0.1:{h.p_proxy}"
        base_ret = f"http://127.0.0.1:{h.p_proxy_ret}"
        async with httpx.AsyncClient(base_url=base, timeout=15.0) as c, \
                   httpx.AsyncClient(base_url=base_ret, timeout=15.0) as cr:

            meta = (await c.get("/ops/meta")).json()
            check("U1a /ops/meta 暴露 1.5s/300s 配置",
                  meta["on_time_deadline_seconds"] == 1.5
                  and meta["retention_seconds"] == 300.0
                  and meta["timezone"] == "UTC", str({k: meta.get(k) for k in
                  ("on_time_deadline_seconds", "retention_seconds", "timezone")}))

            # ---- U1 参数校验 ----
            now = int(time.time())
            r = await c.get("/ops/on-time")
            check("U1b 缺参 -> 400", r.status_code == 400, f"code={r.status_code}")
            r = await c.get("/ops/on-time", params={"start": str(now)})
            check("U1c 缺 end -> 400", r.status_code == 400, f"code={r.status_code}")
            r = await c.get("/ops/on-time",
                            params={"start": "abc", "end": str(now)})
            check("U1d 坏 start -> 400", r.status_code == 400, f"code={r.status_code}")
            r = await c.get("/ops/on-time",
                            params={"start": str(now + 10), "end": str(now)})
            check("U1e start>=end -> 400", r.status_code == 400, f"code={r.status_code}")
            r = await c.get("/ops/on-time",
                            params={"start": str(now - 10), "end": str(now),
                                    "target": "nope"})
            check("U1f 坏 target -> 400", r.status_code == 400, f"code={r.status_code}")

            # ---- U2 空窗（未来 1~120s 的整秒窗口，此时还没有任何设备请求）----
            s_empty, e_empty = await fresh_window()
            r = await get_ops(c, s_empty, e_empty, target="0.9")
            j = r.json()
            check("U2 空窗 -> 200 no_traffic 且计数全 0",
                  r.status_code == 200 and j["verdict"] == "no_traffic"
                  and j["coverage"] == "full"
                  and j["counts"] == {"total": 0, "on_time": 0, "missed": 0, "pending": 0},
                  f"verdict={j.get('verdict')} counts={j.get('counts')}")

            # ---- U3 早于本次启动 ----
            started_int = int(math.floor(meta["started_at"]))
            r = await get_ops(c, started_int - 10, started_int + 30)
            j = r.json()
            check("U3 窗口早于启动 -> coverage_insufficient/before_startup",
                  r.status_code == 200 and j["coverage"] == "insufficient"
                  and "before_startup" in j["coverage_reasons"]
                  and j["verdict"] == "coverage_insufficient" and j["counts"] is None
                  and j["earliest_covered_start"] >= started_int,
                  str({k: j.get(k) for k in ("coverage", "coverage_reasons", "verdict")}))

            # ---- U4 超出保留范围 ----
            r = await get_ops(c, now - 400, now - 390)
            j = r.json()
            check("U4 窗口超出 5 分钟保留 -> outside_retention",
                  j["coverage"] == "insufficient"
                  and "outside_retention" in j["coverage_reasons"],
                  str(j.get("coverage_reasons")))

            # ---- U5 正常快请求 -> on_time ----
            s5, e5 = await fresh_window()
            t0 = time.time()
            r = await c.get("/devices/ops-ok-1")
            elapsed = time.time() - t0
            check("U5a 快请求本身 200 走主路",
                  r.status_code == 200 and r.headers.get("x-upstream") == "primary"
                  and elapsed < 1.0, f"code={r.status_code} el={elapsed:.2f}")
            j = (await get_ops(c, s5, e5, target="1.0")).json()
            check("U5b 窗口计数 total=1/on_time=1",
                  j["counts"] == {"total": 1, "on_time": 1, "missed": 0, "pending": 0},
                  str(j["counts"]))
            check("U5c target=1.0 精确达标 -> met/alarm=false",
                  j["verdict"] == "met" and j["alarm"] is False
                  and j["verdict_zh"] == "达标", j["verdict"])
            j9 = (await get_ops(c, s5, e5, target="0.9")).json()
            check("U5d target=0.9 同样达标", j9["verdict"] == "met", j9["verdict"])
            recs = (await c.get("/ops/records", params={"limit": 20})).json()["records"]
            mine = [x for x in recs if x["device_id"] == "ops-ok-1"]
            check("U5e 记录显示 200 且发完耗时 <1500ms、reason=on_time",
                  len(mine) == 1 and mine[0]["status"] == 200 and mine[0]["sent"] is True
                  and mine[0]["send_elapsed_ms"] is not None
                  and mine[0]["send_elapsed_ms"] < 1500
                  and mine[0]["reason"] == "on_time", str(mine))

            # ---- U6 两路 hang：在途过 SLA 即失约（核心场景）----
            s6, e6 = await fresh_window()
            task6 = asyncio.create_task(c.get(
                "/devices/ops-hang-1",
                params={"primary_hang": 6, "backup_hang": 6}))
            await asyncio.sleep(1.8)  # 已过 1.5s SLA，但代理 3s 才 504
            check("U6a 查询时慢请求仍在途（未结束）", not task6.done())
            j = (await get_ops(c, s6, e6, target="0.9")).json()
            check("U6b 在途但过 1.5s -> 已计 missed=1（不必等请求结束）",
                  j["counts"] == {"total": 1, "on_time": 0, "missed": 1, "pending": 0}
                  and j["classification_reasons"].get("deadline_breached") == 1,
                  f"counts={j['counts']} reasons={j['classification_reasons']}")
            check("U6c target=0.9 -> breached 且 alarm=true（值班屏应告警）",
                  j["verdict"] == "breached" and j["alarm"] is True
                  and j["verdict_zh"] == "失约", f"verdict={j['verdict']}")
            recs = (await c.get("/ops/records", params={"limit": 50})).json()["records"]
            m6 = [x for x in recs if x["device_id"] == "ops-hang-1"]
            check("U6d 明细原因 deadline_breached 且 status 尚未发出",
                  len(m6) == 1 and m6[0]["reason"] == "deadline_breached"
                  and m6[0]["sent"] is False, str(m6[0] if m6 else None))
            r6 = await task6
            check("U6e 慢请求最终 504", r6.status_code == 504, f"code={r6.status_code}")
            await asyncio.sleep(0.1)
            j = (await get_ops(c, s6, e6, target="0.9")).json()
            recs = (await c.get("/ops/records", params={"limit": 50})).json()["records"]
            m6 = [x for x in recs if x["device_id"] == "ops-hang-1"][0]
            check("U6f 结束后仍 missed，细因 failed_status(504)",
                  j["counts"]["missed"] == 1 and j["counts"]["on_time"] == 0
                  and m6["reason"] == "failed_status" and m6["status"] == 504,
                  f"counts={j['counts']} rec={m6['reason']}/{m6['status']}")

            # ---- U7 迟到的 200 ----
            s7, e7 = await fresh_window()
            task7 = asyncio.create_task(
                c.get("/devices/ops-late-1", params={"delay": 2.0}))
            await asyncio.sleep(1.7)
            check("U7a 迟到 200 在 1.7s 时仍在途", not task7.done())
            j = (await get_ops(c, s7, e7, target="0.9")).json()
            check("U7b 过 SLA 未发完 -> 先按 deadline_breached 计 missed",
                  j["counts"] == {"total": 1, "on_time": 0, "missed": 1, "pending": 0},
                  str(j["counts"]))
            t7 = time.time()
            r7 = await task7
            el7 = time.time() - t7 + 1.7
            check("U7c 代理最终发出 200（主路约 2.0s）",
                  r7.status_code == 200 and r7.headers.get("x-upstream") == "primary"
                  and 1.7 < el7 < 2.8, f"code={r7.status_code} elapsed~{el7:.2f}")
            j = (await get_ops(c, s7, e7, target="0.9")).json()
            recs = (await c.get("/ops/records", params={"limit": 50})).json()["records"]
            m7 = [x for x in recs if x["device_id"] == "ops-late-1"][0]
            check("U7d 迟到的 200 算失约 late_200，发完耗时 >1500ms",
                  j["counts"] == {"total": 1, "on_time": 0, "missed": 1, "pending": 0}
                  and m7["reason"] == "late_200" and m7["status"] == 200
                  and (m7["send_elapsed_ms"] or 0) > 1500,
                  f"counts={j['counts']} rec={m7['reason']} {m7['send_elapsed_ms']}ms")

            # ---- U8 pending 观测 ----
            s8, e8 = await fresh_window()
            task8 = asyncio.create_task(
                c.get("/devices/ops-pend-1", params={"delay": 0.7}))
            await asyncio.sleep(0.25)
            j = (await get_ops(c, s8, e8, target="0.9")).json()
            check("U8a 0.25s 时查询：在途且未满 1.5s -> pending=1",
                  j["counts"] == {"total": 1, "on_time": 0, "missed": 0, "pending": 1}
                  and j["classification_reasons"].get("pending") == 1,
                  f"counts={j['counts']}")
            r8 = await task8
            check("U8b 待定请求最终 200", r8.status_code == 200)
            j = (await get_ops(c, s8, e8, target="0.9")).json()
            check("U8c 完成后转为 on_time=1",
                  j["counts"] == {"total": 1, "on_time": 1, "missed": 0, "pending": 0},
                  str(j["counts"]))

            # ---- U9 三态之"待定"端到端 ----
            s9, e9 = await fresh_window()
            fast = await asyncio.gather(*[
                c.get(f"/devices/ops-verdict-{i}") for i in range(4)])
            check("U9a 4 笔快请求全部 200", all(x.status_code == 200 for x in fast))
            p9 = asyncio.create_task(
                c.get("/devices/ops-verdict-p", params={"delay": 0.8}))
            await asyncio.sleep(0.25)
            j = (await get_ops(c, s9, e9, target="0.9")).json()
            check("U9b 4 按时 +1 待定 @0.9 -> verdict=pending（待定全按时 5/5 才够）",
                  j["counts"] == {"total": 5, "on_time": 4, "missed": 0, "pending": 1}
                  and j["verdict"] == "pending" and j["alarm"] is False
                  and j["verdict_zh"] == "待定"
                  and j["decision"]["max_possible_on_time"] == 5,
                  f"counts={j['counts']} verdict={j['verdict']}")
            j1 = (await get_ops(c, s9, e9, target="1.0")).json()
            check("U9c target=1.0 且有 1 待定 -> 仍 pending（当前 4<5）",
                  j1["verdict"] == "pending", j1["verdict"])
            r9 = await p9
            check("U9d 待定请求按时完成 200", r9.status_code == 200)
            await asyncio.sleep(0.1)
            j = (await get_ops(c, s9, e9, target="0.9")).json()
            check("U9e 全部按时后 -> met 达标",
                  j["counts"] == {"total": 5, "on_time": 5, "missed": 0, "pending": 0}
                  and j["verdict"] == "met", f"counts={j['counts']} verdict={j['verdict']}")

            # ---- U10 路径过滤 ----
            s10, e10 = await fresh_window()
            await c.get("/devices/ops-filter-1")
            await c.get("/health")
            await c.get("/ops/meta")
            r404 = await c.get("/this-path-does-not-exist")
            j = (await get_ops(c, s10, e10)).json()
            check("U10 只计设备 GET：/health、/ops/*、404 均不计",
                  r404.status_code == 404 and j["counts"]["total"] == 1
                  and j["counts"]["on_time"] == 1,
                  f"404code={r404.status_code} counts={j['counts']}")

            # ---- U11 并发 3 个慢请求在途判定 ----
            s11, e11 = await fresh_window()
            tasks11 = [asyncio.create_task(c.get(
                f"/devices/ops-conc-{i}",
                params={"primary_hang": 6, "backup_hang": 6})) for i in range(3)]
            await asyncio.sleep(1.8)
            check("U11a 三个慢请求均仍在途", all(not t.done() for t in tasks11))
            j = (await get_ops(c, s11, e11, target="0.9")).json()
            check("U11b 并发在途 -> total=3/missed=3，verdict=breached/alarm",
                  j["counts"] == {"total": 3, "on_time": 0, "missed": 3, "pending": 0}
                  and j["verdict"] == "breached" and j["alarm"] is True,
                  f"counts={j['counts']} verdict={j['verdict']}")
            rs = await asyncio.gather(*tasks11)
            check("U11c 三个请求最终全部 504",
                  all(x.status_code == 504 for x in rs),
                  f"codes={[x.status_code for x in rs]}")

            # ---- U12 别名路径 + ISO 参数 + 百分数 target ----
            s12, e12 = await fresh_window()
            await c.get("/devices/ops-alias-1")
            iso_s = ops.iso_utc(s12)
            iso_e = ops.iso_utc(e12)
            r = await c.get("/_internal/on-time",
                             params={"start": iso_s, "end": iso_e, "target": "90"})
            j = r.json()
            check("U12 别名路径 + ISO8601 窗口 + 百分数 target=90",
                  r.status_code == 200 and j["coverage"] == "full"
                  and j["counts"]["total"] == 1 and j["counts"]["on_time"] == 1
                  and j["target_rate"] == 0.9 and j["verdict"] == "met",
                  f"code={r.status_code} j={j.get('counts')} target={j.get('target_rate')}")

            # ---- U13 保留期（独立短保留代理，2s）----
            meta_r = (await cr.get("/ops/meta")).json()
            rs13 = int(time.time()) - 1
            re13 = rs13 + 60
            r = await cr.get("/devices/ops-retention-1")
            check("U13a 短保留代理上请求成功", r.status_code == 200, f"code={r.status_code}")
            j = (await cr.get("/ops/on-time",
                              params={"start": rs13, "end": re13, "target": "0.9"})).json()
            check("U13b 刚产生的记录在窗口内可判定",
                  j["coverage"] == "full" and j["counts"]["total"] == 1
                  and j["counts"]["on_time"] == 1, str(j.get("counts")))
            await asyncio.sleep(2.6)  # 超过 2s 保留期
            j = (await cr.get("/ops/on-time",
                              params={"start": rs13, "end": re13, "target": "0.9"})).json()
            check("U13c 超过保留期 -> outside_retention 覆盖不足",
                  j["coverage"] == "insufficient"
                  and "outside_retention" in j["coverage_reasons"],
                  str(j.get("coverage_reasons")))
            recs = (await cr.get("/ops/records", params={"limit": 100})).json()
            check("U13d 过期记录已从仓中清理",
                  recs["records"] == [] and recs["retention_seconds"] == 2.0,
                  f"n={len(recs['records'])}")

    except Exception as exc:  # noqa: BLE001
        check("harness", False, f"异常: {type(exc).__name__}: {exc}")
        h.dump_logs()
    finally:
        h.stop()

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n运维 API 自测共 {len(RESULTS)} 项，失败 {len(failed)} 项")
    if failed:
        print("失败项:", failed)
        return 1
    print("运维 API 全部通过 ✔")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
