"""设备状态镜像服务（模拟回源）。

支持通过查询参数模拟异常回包，供代理演示使用：
  delay=<秒>          整体延迟后才开始响应
  hang=<秒>           只回响应头，正文挂起指定秒数（测试"先到响应头不算成功"）
  truncate=1          正文发一半直接断开（测试截断）
  status=<码>         返回非 200（测试主路报错）

参数支持通用名（delay）和按角色前缀（primary_delay / backup_delay），
带角色前缀的参数优先。
"""
from __future__ import annotations

import asyncio
import json
import os
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

ROLE = os.getenv("MIRROR_ROLE", "mirror")
SERVICE_NAME = os.getenv("SERVICE_NAME", ROLE)

app = FastAPI(title=f"device-status-mirror ({ROLE})")


def _param(request: Request, name: str) -> str | None:
    """取参数：角色前缀名（primary_/backup_）优先。

    一旦请求里带了任何角色前缀参数，就按角色严格隔离，不再回退通用名，
    避免 primary_* 故障参数漏到备路、备路被连带打挂。
    """
    q = request.query_params
    prefixed = q.get(f"{ROLE}_{name}")
    if prefixed is not None:
        return prefixed
    if any(k.startswith(("primary_", "backup_")) for k in q):
        return None
    return q.get(name)


def _float_param(request: Request, name: str, default: float = 0.0) -> float:
    raw = _param(request, name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _int_param(request: Request, name: str, default: int = 0) -> int:
    raw = _param(request, name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@app.get("/health")
async def health() -> dict:
    return {"ok": True, "role": ROLE, "service": SERVICE_NAME}


@app.get("/devices/{device_id}")
async def get_device(device_id: str, request: Request):
    delay = _float_param(request, "delay")
    hang = _float_param(request, "hang")
    truncate = _int_param(request, "truncate")
    status = _int_param(request, "status", default=200)

    if delay > 0:
        await asyncio.sleep(delay)

    if status != 200:
        return JSONResponse(
            status_code=status,
            content={
                "error": f"simulated upstream error {status}",
                "device_id": device_id,
                "mirror": ROLE,
            },
        )

    body = {
        "device_id": device_id,
        "online": True,
        "last_heartbeat": "2026-12-01T08:30:00Z",
        "mirror": ROLE,
        "served_by": SERVICE_NAME,
    }
    payload = json.dumps(body, ensure_ascii=False)

    if hang > 0:
        # 先回响应头，正文长时间不到 —— 代理不能据此判定成功。
        async def hanging_stream():
            yield b""
            await asyncio.sleep(hang)
            yield payload.encode("utf-8")

        return StreamingResponse(hanging_stream(), media_type="application/json")

    if truncate:
        # 只发半截 JSON 后直接断开连接。
        # 不设置 Content-Length：让对端通过"连接提前关闭"识别正文截断，
        # （httpx 会抛 RemoteProtocolError，代理据此判定该路失败）。
        half = payload[: max(1, len(payload) // 2)].encode("utf-8")

        async def truncated_stream():
            yield half

        return StreamingResponse(
            truncated_stream(),
            media_type="application/json",
        )

    return JSONResponse(
        content=body,
        headers={"X-Mirror": ROLE, "X-Served-At": f"{time.time():.3f}"},
    )
