"""厂区值班屏代理：按设备号查在线状态和最近心跳。

策略（两路共用从接单起算的时限）：
1. 收到 GET 先查主镜像；
2. 主路报错，或超过设定等待时间还没"收完完整可解析的 200 JSON"时，
   有名额就向备镜像补发一次；
3. 只有先收齐且能解析的 HTTP 200 JSON 才算成功——响应头先到、正文截断、
   非 200、JSON 解析失败都不算；
4. 到总时限仍无完整结果则返回 504 超时；
5. 备路有全局在途上限，名额在本地回源结束（成功/失败/取消）后才释放，
   即使客户端已通过主路拿到结果；名额用完时主路照常工作。
"""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import config
from .limiter import BackupSlotLimiter
from .ops import OpsRecordingMiddleware, recorder as ops_recorder
from .ops import router as ops_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 全局共享 client：客户端拿到主路结果返回后，在途的后台备路回源仍要继续，
    # 不能随单个请求结束而关闭连接。
    app.state.http_client = httpx.AsyncClient(
        timeout=config.UPSTREAM_HTTP_TIMEOUT,
    )
    try:
        yield
    finally:
        await app.state.http_client.aclose()


app = FastAPI(title="device-status-proxy", lifespan=lifespan)

# 运维按时率 API（/ops/on-time 等）：路由 + 纯 ASGI 接单/发答计时中间件。
# 中间件与 API 共用 ops.recorder 单例；只统计 GET /devices/{device_id}。
app.include_router(ops_router)
app.add_middleware(OpsRecordingMiddleware, rec=ops_recorder)

# 进程级全局备路在途名额
backup_limiter = BackupSlotLimiter(config.BACKUP_MAX_INFLIGHT)

# 演示/自测用：记录每次请求的调度轨迹
traces: list[dict[str, Any]] = []
TRACES_MAX = 50


class UpstreamFailure(Exception):
    """回源未得到完整可解析的 200 JSON。"""


async def fetch_mirror(
    client: httpx.AsyncClient,
    base_url: str,
    device_id: str,
    query_string: str,
    deadline: float,
) -> dict[str, Any]:
    """完整取回一路回源结果。

    成功条件全部满足才返回 JSON：连接建立、收到完整正文（httpx 内部读流，
    连接提前断开会抛异常）、状态码 200、正文可解析为 JSON。
    响应头先到但正文挂起、正文截断都会在 await client.get 处抛异常。
    """
    loop = asyncio.get_event_loop()
    remaining = deadline - loop.time()
    if remaining <= 0:
        raise UpstreamFailure("deadline already reached")

    url = f"{base_url.rstrip('/')}/devices/{device_id}"
    if query_string:
        url = f"{url}?{query_string}"

    try:
        # timeout 取剩余时限：两路共用同一个 deadline
        resp = await client.get(
            url,
            timeout=min(remaining, config.UPSTREAM_HTTP_TIMEOUT),
        )
    except httpx.HTTPError as exc:
        # 连接错误、读超时、正文截断导致的读错误都在这里
        raise UpstreamFailure(f"{type(exc).__name__}: {exc}") from exc

    if resp.status_code != 200:
        raise UpstreamFailure(f"non-200 status: {resp.status_code}")

    try:
        data = resp.json()
    except json.JSONDecodeError as exc:
        raise UpstreamFailure(f"invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise UpstreamFailure("JSON body is not an object")
    return data


def _record(trace: dict[str, Any]) -> None:
    traces.append(trace)
    if len(traces) > TRACES_MAX:
        del traces[: len(traces) - TRACES_MAX]


@app.get("/health")
async def health() -> dict:
    return {"ok": True, "backup_limiter": backup_limiter.stats()}


@app.get("/_internal/traces")
async def get_traces() -> dict:
    return {"traces": traces, "limiter": backup_limiter.stats()}


@app.get("/devices/{device_id}")
async def proxy_device(device_id: str, request: Request):
    loop = asyncio.get_event_loop()
    started = loop.time()
    # 两路共用、从接单起算的时限
    deadline = started + config.TOTAL_TIMEOUT
    trace: dict[str, Any] = {
        "device_id": device_id,
        "started_at": started,
        "total_timeout": config.TOTAL_TIMEOUT,
        "primary_wait": config.PRIMARY_WAIT,
        "primary": None,
        "backup": None,
        "result": None,
        "elapsed_ms": None,
    }

    client = request.app.state.http_client

    primary_task = asyncio.create_task(
        fetch_mirror(
            client, config.PRIMARY_URL, device_id,
            request.url.query, deadline,
        ),
        name="primary-fetch",
    )

    def _primary_done(task: asyncio.Task) -> None:
        # 消费任务异常（竞速落败/超时取消的路径不会再 result()）
        entry = trace.get("primary") or {}
        if task.cancelled():
            entry.setdefault("final", "cancelled")
        elif (exc := task.exception()) is not None:
            entry.setdefault("final", f"failed: {exc}")
        trace["primary"] = entry

    primary_task.add_done_callback(_primary_done)

    backup_task: asyncio.Task | None = None
    backup_launched = False

    def _backup_done(task: asyncio.Task) -> None:
        # 消费后台任务异常，避免 "Task exception was never retrieved"；
        # 客户端若已走主路返回，这里只在轨迹里补记备路结局。
        entry = trace.get("backup") or {}
        if task.cancelled():
            entry["final"] = "cancelled"
        elif (exc := task.exception()) is not None:
            entry["final"] = f"failed: {exc}"
        else:
            entry["final"] = "completed"
        trace["backup"] = entry

    async def launch_backup(reason: str) -> None:
        """补发一次备路；名额获取本身也受总时限约束。

        名额耗尽时任务在信号量上排队（不影响主路），到总时限仍拿不到
        名额会被取消。
        """
        nonlocal backup_task, backup_launched
        if backup_launched:
            return
        backup_launched = True
        trace["backup"] = {
            "launched": True,
            "reason": reason,
            "launched_at_ms": round((loop.time() - started) * 1000, 1),
        }

        async def run_backup() -> dict[str, Any]:
            # 名额在整个本地回源期间占用，结束（含异常/取消）后才释放
            async with backup_limiter.acquire_slot():
                return await fetch_mirror(
                    client, config.BACKUP_URL, device_id,
                    request.url.query, deadline,
                )

        backup_task = asyncio.create_task(run_backup(), name="backup-fetch")
        backup_task.add_done_callback(_backup_done)

    # 阶段一：等主路收完，或等过主路等待窗口/总时限。
    # 一旦补发备路就跳出本阶段，交给阶段二的两路竞速统一处理，
    # 避免主路长期 pending 时备路完成事件无人接收。
    while not primary_task.done():
        now = loop.time()
        if now >= deadline:
            break
        if not backup_launched and now >= started + config.PRIMARY_WAIT:
            await launch_backup("primary_wait_exceeded")
            break
        timeout = (started + config.PRIMARY_WAIT - now) \
            if not backup_launched else (deadline - now)
        done, _ = await asyncio.wait(
            {primary_task}, timeout=max(timeout, 0.0),
            return_when=asyncio.FIRST_COMPLETED)
        if done:
            break  # 主路结束（成功或失败），下面统一判定

    # 阶段二/三：两路竞速——谁先收齐完整可解析的 200 JSON 就返回谁。
    # 主路报错时补发备路；备路失败不影响仍在途的主路。
    primary_judged = False

    def record_primary_failure(exc: UpstreamFailure) -> None:
        trace["primary"] = {"ok": False, "error": str(exc)}

    while True:
        # 主路若刚结束（成功/失败），先做一次判定
        if not primary_judged and primary_task.done() \
                and not primary_task.cancelled():
            primary_judged = True
            try:
                data = primary_task.result()
            except UpstreamFailure as exc:
                record_primary_failure(exc)
                if not backup_launched:
                    await launch_backup("primary_error")
            else:
                trace["primary"] = {
                    "ok": True,
                    "elapsed_ms": round((loop.time() - started) * 1000, 1),
                }
                trace["result"] = "primary"
                trace["elapsed_ms"] = trace["primary"]["elapsed_ms"]
                _record(trace)
                # 不取消已在途的备路：名额必须等本地回源结束才释放，
                # 它会自然跑完或在总时限处被兜底（后台任务）。
                return JSONResponse(
                    content=data,
                    headers={
                        "X-Upstream": "primary",
                        "X-Proxy-Elapsed-Ms": str(trace["elapsed_ms"]),
                    },
                )

        # 收集仍在途的任务，受同一个总时限约束
        watch = {t for t in (primary_task, backup_task)
                 if t is not None and not t.done()}
        remaining = deadline - loop.time()
        if not watch or remaining <= 0:
            break
        # 竞速：任一路先完成即唤醒（默认 ALL_COMPLETED 会等齐两路，
        # 备路即使先收完也要陪主路等到总时限）
        done, _ = await asyncio.wait(
            watch, timeout=remaining,
            return_when=asyncio.FIRST_COMPLETED)
        if not done:
            break  # 总时限到期

        for task in done:
            if task is backup_task:
                try:
                    data = task.result()
                except UpstreamFailure as exc:
                    trace["backup"] = {
                        **(trace["backup"] or {}), "ok": False,
                        "error": str(exc),
                    }
                    # 备路失败：主路若还在途就继续等，下一轮处理
                    continue
                trace["backup"] = {
                    **(trace["backup"] or {}), "ok": True,
                }
                trace["result"] = "backup"
                trace["elapsed_ms"] = round(
                    (loop.time() - started) * 1000, 1)
                _record(trace)
                return JSONResponse(
                    content=data,
                    headers={
                        "X-Upstream": "backup",
                        "X-Proxy-Elapsed-Ms": str(trace["elapsed_ms"]),
                    },
                )
            # primary_task 完成：交回循环顶部判定（可能成功或失败补发）

    # 阶段四：到期仍无完整结果 → 取消在途任务后报超时
    for task in (primary_task, backup_task):
        if task is not None and not task.done():
            task.cancel()
    for task in (primary_task, backup_task):
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=0.5)
            except BaseException:
                pass

    trace["result"] = "timeout"
    trace["elapsed_ms"] = round((loop.time() - started) * 1000, 1)
    _record(trace)
    return JSONResponse(
        status_code=504,
        content={
            "error": "timeout: no complete parseable HTTP 200 JSON "
                     "from either mirror before deadline",
            "device_id": device_id,
            "trace": {
                "primary": trace["primary"],
                "backup": trace["backup"],
            },
        },
    )
