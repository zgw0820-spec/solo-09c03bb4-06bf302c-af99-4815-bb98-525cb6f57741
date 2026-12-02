"""运维 API：设备 GET 按时率判定（值班屏变慢时，慢请求仍在途即可判断是否告警）。

口径（与需求逐条对应）：

1. 统计对象只有 ``GET /devices/{device_id}`` 这类设备查询；按**代理接单时刻**
   （ASGI 入口收到请求的时刻）落入半开窗口 ``start <= accepted_at < end``。
   ``start``/``end`` 是 UTC 整秒：支持 Unix epoch 整秒（``1796190000``）或
   UTC ISO8601 整秒字符串（``2026-12-02T05:40:00Z``）。
2. **按时**：接单后 ``ON_TIME_SECONDS``（固定口径 1.5s）内，由代理向客户端
   **发完**有效的 HTTP 200 答复。这里用纯 ASGI 中间件包装 ``send``，在最后一个
   ``http.response.body`` 消息真正 ``await send`` 完成时打戳——度量的是代理把
   完整答复交给服务器传输层的时刻，而不是上游镜像回包完成、也不是响应头到达。
3. 三个计数（以窗口内接单总数为分母，三者之和恒等于 total）：
   - ``on_time``  ：1.5s 内发完有效 200；
   - ``missed``   ：已失败（发完非 200）、迟到的 200（>1.5s 才发完）、
                    或查询时刻虽仍在途但距接单已到/过 1.5s（到时仍没发完有效答复）；
   - ``pending``  ：查询时刻仍在途且距接单不足 1.5s，仍有按时可能的其余请求。
   关键：慢请求不用等结束——超过 1.5s 仍未发完有效 200 就立即计入失约，
   这正是"慢请求还没结束前判断是否该告警"。
4. 判定（``target`` 目标按时率，0~1 小数；传 >1 的数按百分数理解，如 95 -> 0.95）：
   - 窗口内 total=0                       -> ``no_traffic``  无流量；
   - on_time 已够（on_time/total>=target）-> ``met``          达标；
   - 待定全按时也不够
     （(on_time+pending)/total<target）   -> ``breached``    失约（应告警）；
   - 其余                                 -> ``pending``     待定。
5. 数据只保留最近 ``RETENTION_SECONDS``（默认 300s=5 分钟）。所查窗口起点
   早于本进程启动时刻（``before_startup``），或早于保留下界
   （``outside_retention``），一律报 ``coverage=insufficient``，不给判定。
"""
from __future__ import annotations

import asyncio
import math
import re
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from . import config

#: 按时时限（秒）：需求固定为接单后 1.5s
ON_TIME_SECONDS = float(config.OPS_ON_TIME_SECONDS)
#: 记录保留时长（秒）：最近 5 分钟
RETENTION_SECONDS = float(config.OPS_RETENTION_SECONDS)
#: 记录条数硬上限，防止异常流量下内存无限增长
MAX_RECORDS = int(config.OPS_MAX_RECORDS)
#: 默认目标按时率（小数）
DEFAULT_TARGET = Decimal(str(config.OPS_DEFAULT_TARGET))

DEVICE_PATH_RE = re.compile(r"^/devices/[^/]+$")
_ISO_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?"
    r"(?:Z|[+-]\d{2}:?\d{2})?$"
)

# 判定 token -> 中文结论
VERDICT_ZH = {
    "met": "达标",
    "breached": "失约",
    "pending": "待定",
    "no_traffic": "无流量",
    "coverage_insufficient": "覆盖不足",
}


class OpsParamError(ValueError):
    """运维 API 参数错误（映射为 HTTP 400）。"""


@dataclass
class RequestRecord:
    """一次设备 GET 的接单/发答观测记录。"""

    seq: int
    accepted_wall: float          # 接单时刻，time.time()，UTC epoch 秒（落窗用）
    accepted_mono: float           # 接单时刻，time.monotonic()（时延判定用）
    method: str
    path: str
    device_id: str | None
    status: int | None = None     # 代理最终发出的 HTTP 状态码
    sent_mono: float | None = None   # 最后一个 body 消息 send 完成的单调钟时刻
    sent_wall: float | None = None
    send_completed: bool = False
    error: str | None = None


def iso_utc(epoch_seconds: float) -> str:
    """epoch 秒 -> UTC ISO8601 字符串（整秒部分）。"""
    return datetime.fromtimestamp(
        math.floor(epoch_seconds), tz=timezone.utc
    ).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_window_second(raw: str | None, param: str) -> int:
    """把 UTC 整秒入参解析为 epoch 整秒。

    接受：``1796190000`` / ``"1796190000"``（epoch 秒，允许小数但按整秒取整）、
    ``2026-12-02T05:40:00Z``、``2026-12-02 05:40:00+00:00`` 等 ISO8601。
     naive ISO 时间按 UTC 处理。
    """
    if raw is None or str(raw).strip() == "":
        raise OpsParamError(f"缺少必填参数 {param}（UTC 整秒 epoch 秒或 ISO8601）")
    s = str(raw).strip()
    if _ISO_RE.match(s):
        text = s[:-1] + "+00:00" if s.endswith("Z") else s
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise OpsParamError(f"参数 {param} 的时间格式无法解析: {s!r}") from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(math.floor(dt.timestamp()))
    try:
        return int(math.floor(float(s)))
    except (TypeError, ValueError) as exc:
        raise OpsParamError(
            f"参数 {param} 必须是 UTC 整秒（epoch 秒整数，如 1796190000，"
            f"或 ISO8601 如 2026-12-02T05:40:00Z），收到 {s!r}"
        ) from exc


def parse_target(raw: str | None) -> Decimal:
    """解析目标按时率。

    - 空值 -> 默认 0.95；
    - ``0.9`` / ``0.95`` -> 小数比率；
    - ``90`` / ``95`` / ``"95%"`` -> 百分数，除以 100；
    - 合法范围归一化后为 (0, 1]。
    """
    if raw is None or str(raw).strip() == "":
        return DEFAULT_TARGET
    s = str(raw).strip()
    if s.endswith("%"):
        s = s[:-1].strip()
    try:
        value = Decimal(s)
    except (InvalidOperation, ValueError) as exc:
        raise OpsParamError(
            f"target 必须是 0~1 的小数（如 0.9）或百分数（如 90 / 90%），收到 {raw!r}"
        ) from exc
    if value > Decimal(1):
        value = value / Decimal(100)
    if value <= 0 or value > 1:
        raise OpsParamError(
            f"target 归一化后必须在 (0, 1] 之间，收到 {raw!r}"
        )
    return value


def decide_verdict(
    total: int,
    on_time: int,
    pending: int,
    target: Decimal,
) -> tuple[str, str, bool]:
    """纯函数判定，便于单测。返回 (verdict_token, 中文结论, 是否应告警)。"""
    if total <= 0:
        return "no_traffic", VERDICT_ZH["no_traffic"], False
    need = target * Decimal(total)
    if Decimal(on_time) >= need:
        return "met", VERDICT_ZH["met"], False
    if Decimal(on_time + pending) < need:
        return "breached", VERDICT_ZH["breached"], True
    return "pending", VERDICT_ZH["pending"], False


class OpsRecorder:
    """进程级设备请求记录仓：环形保留 + 按窗口分类计数。

    所有方法都在事件循环线程内被调用（ASGI 中间件 / API 协程），无需加锁。
    """

    def __init__(
        self,
        *,
        on_time_seconds: float = ON_TIME_SECONDS,
        retention_seconds: float = RETENTION_SECONDS,
        max_records: int = MAX_RECORDS,
        started_at_wall: float | None = None,
        started_at_mono: float | None = None,
    ) -> None:
        self.on_time_seconds = float(on_time_seconds)
        self.retention_seconds = float(retention_seconds)
        self.max_records = int(max_records)
        # 本次代理进程启动时刻（模块导入即记录，与 uvicorn 拉起进程同刻量级）
        self.started_at_wall = started_at_wall if started_at_wall is not None else time.time()
        self.started_at_mono = started_at_mono if started_at_mono is not None else time.monotonic()
        self._records: deque[RequestRecord] = deque(maxlen=self.max_records)
        self._seq = 0
        self.device_requests_total = 0

    # ---- 写入（由中间件调用） ----

    def begin(self, *, method: str, path: str, device_id: str | None) -> RequestRecord:
        self._seq += 1
        rec = RequestRecord(
            seq=self._seq,
            accepted_wall=time.time(),
            accepted_mono=time.monotonic(),
            method=method,
            path=path,
            device_id=device_id,
        )
        self._records.append(rec)
        self.device_requests_total += 1
        return rec

    def mark_response_start(self, rec: RequestRecord, status: int | None) -> None:
        rec.status = status

    def mark_sent(self, rec: RequestRecord) -> None:
        rec.sent_mono = time.monotonic()
        rec.sent_wall = time.time()
        rec.send_completed = True

    def mark_error(self, rec: RequestRecord, error: BaseException | str) -> None:
        if not rec.send_completed:
            rec.error = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)

    # ---- 维护 / 查询 ----

    def prune(self, now_wall: float | None = None) -> int:
        """丢弃早于保留下界的记录，返回删除条数。"""
        now_wall = time.time() if now_wall is None else now_wall
        floor = now_wall - self.retention_seconds
        removed = 0
        while self._records and self._records[0].accepted_wall < floor:
            self._records.popleft()
            removed += 1
        return removed

    def coverage_problems(self, start: int, now_wall: float) -> list[str]:
        """返回窗口覆盖问题代码列表；空列表表示窗口完全在可覆盖范围内。"""
        problems: list[str] = []
        if start < int(math.floor(self.started_at_wall)):
            problems.append("before_startup")
        if start < now_wall - self.retention_seconds:
            problems.append("outside_retention")
        return problems

    def window_records(self, start: int, end: int) -> list[RequestRecord]:
        return [
            rec for rec in self._records
            if start <= rec.accepted_wall < end
        ]

    def classify(
        self, rec: RequestRecord, now_mono: float | None = None
    ) -> tuple[str, str]:
        """返回 (计数桶 on_time/missed/pending, 细因 reason)。

        分类在查询时刻实时计算：仍在途且超过 1.5s 的请求立即算失约，
        即使代理还没发出任何答复。
        """
        now_mono = time.monotonic() if now_mono is None else now_mono
        deadline_mono = rec.accepted_mono + self.on_time_seconds

        if rec.send_completed:
            latency = (rec.sent_mono or now_mono) - rec.accepted_mono
            if rec.status == 200 and latency <= self.on_time_seconds + 1e-9:
                return "on_time", "on_time"
            if rec.status == 200:
                return "missed", "late_200"
            if rec.status is not None:
                return "missed", "failed_status"
            # 发完了但没有状态码（理论上不会发生）：按失败处理
            return "missed", "send_error"

        if rec.error is not None:
            return "missed", "send_error"

        if now_mono >= deadline_mono:
            return "missed", "deadline_breached"
        return "pending", "pending"

    def evaluate(
        self,
        start: int,
        end: int,
        target: Decimal,
        *,
        now_wall: float | None = None,
        now_mono: float | None = None,
    ) -> dict[str, Any]:
        """对一个已通过覆盖检查的窗口做完整判定，返回 API 载荷主体。"""
        now_wall = time.time() if now_wall is None else now_wall
        now_mono = time.monotonic() if now_mono is None else now_mono
        self.prune(now_wall)

        records = self.window_records(start, end)
        counts = {"on_time": 0, "missed": 0, "pending": 0}
        reasons: dict[str, int] = {}
        for rec in records:
            bucket, reason = self.classify(rec, now_mono)
            counts[bucket] += 1
            reasons[reason] = reasons.get(reason, 0) + 1

        total = len(records)
        verdict, verdict_zh, alert = decide_verdict(
            total, counts["on_time"], counts["pending"], target
        )

        def rate(n: int) -> float:
            return round(n / total, 4) if total else 0.0

        need_count = math.ceil(float(target) * total - 1e-12) if total else 0
        max_possible_on_time = counts["on_time"] + counts["pending"]

        if total == 0:
            message = (
                f"窗口 {iso_utc(start)} ~ {iso_utc(end)}（UTC）内没有设备 GET 接单记录，"
                "报无流量。"
            )
        elif verdict == "met":
            message = (
                f"窗口内接单 {total} 笔，按时 {counts['on_time']} 笔"
                f"（按时率 {rate(counts['on_time']) * 100:.1f}%），"
                f"已达到目标 {float(target) * 100:g}%，判定达标。"
            )
        elif verdict == "breached":
            message = (
                f"窗口内接单 {total} 笔：按时 {counts['on_time']}、失约 {counts['missed']}、"
                f"待定 {counts['pending']}；按时率 {rate(counts['on_time']) * 100:.1f}% "
                f"低于目标 {float(target) * 100:g}%，且待定全部按时最多 "
                f"{max_possible_on_time}/{total}="
                f"{rate(max_possible_on_time) * 100:.1f}% 仍不够，判定失约，应告警。"
            )
        else:
            message = (
                f"窗口内接单 {total} 笔：按时 {counts['on_time']}、失约 {counts['missed']}、"
                f"待定 {counts['pending']}；当前按时率 {rate(counts['on_time']) * 100:.1f}% "
                f"未达目标 {float(target) * 100:g}%，但待定全部按时可达 "
                f"{max_possible_on_time}/{total}="
                f"{rate(max_possible_on_time) * 100:.1f}%，判定待定，继续观察。"
            )

        return {
            "window": {
                "start": start,
                "end": end,
                "start_utc": iso_utc(start),
                "end_utc": iso_utc(end),
                "boundary": "half-open: start <= accepted_at < end",
            },
            "target_rate": float(target),
            "target_percent": round(float(target) * 100, 4),
            "on_time_deadline_seconds": self.on_time_seconds,
            "retention_seconds": self.retention_seconds,
            "server_time": round(now_wall, 3),
            "server_time_utc": iso_utc(now_wall),
            "started_at": round(self.started_at_wall, 3),
            "started_at_utc": iso_utc(self.started_at_wall),
            "coverage": "full",
            "coverage_reasons": [],
            "counts": {
                "total": total,
                "on_time": counts["on_time"],
                "missed": counts["missed"],
                "pending": counts["pending"],
            },
            # 顶层扁平别名，方便不同调用方直接取数
            "total": total,
            "on_time": counts["on_time"],
            "missed": counts["missed"],
            "pending": counts["pending"],
            "total_count": total,
            "on_time_count": counts["on_time"],
            "missed_count": counts["missed"],
            "pending_count": counts["pending"],
            "ontime": counts["on_time"],
            "rates": {
                "on_time": rate(counts["on_time"]),
                "missed": rate(counts["missed"]),
                "pending": rate(counts["pending"]),
            },
            "classification_reasons": reasons,
            "verdict": verdict,
            "status": verdict,  # 别名
            "verdict_zh": verdict_zh,
            "alarm": alert,
            "decision": {
                "target_rate": float(target),
                "required_on_time": need_count,
                "current_on_time": counts["on_time"],
                "pending": counts["pending"],
                "max_possible_on_time": max_possible_on_time,
                "rule": (
                    "on_time/total >= target -> met; "
                    "(on_time+pending)/total < target -> breached; else pending"
                ),
            },
            "message": message,
        }

    def list_records(self, limit: int = 100) -> list[dict[str, Any]]:
        now_mono = time.monotonic()
        out: list[dict[str, Any]] = []
        for rec in self._records:
            bucket, reason = self.classify(rec, now_mono)
            latency_ms = None
            if rec.sent_mono is not None:
                latency_ms = round((rec.sent_mono - rec.accepted_mono) * 1000, 1)
            age_ms = round((now_mono - rec.accepted_mono) * 1000, 1)
            out.append({
                "seq": rec.seq,
                "device_id": rec.device_id,
                "path": rec.path,
                "accepted_at": round(rec.accepted_wall, 3),
                "accepted_at_utc": iso_utc(rec.accepted_wall),
                "age_ms": age_ms,
                "status": rec.status,
                "sent": rec.send_completed,
                "send_elapsed_ms": latency_ms,
                "bucket": bucket,
                "reason": reason,
                "error": rec.error,
            })
        return out[-limit:]


#: 进程级单例：ASGI 中间件写入、API 读取，必须是同一个实例
recorder = OpsRecorder()


class OpsRecordingMiddleware:
    """纯 ASGI 中间件：为设备 GET 打接单/发完时间戳。

    不用 BaseHTTPMiddleware：它对响应体的包装会经过额外的队列/流式层，
    而这里直接包装原始 ``send``，能在代理真正把最后一个 body 消息发出时精确打戳。
    """

    def __init__(self, app: Any, rec: OpsRecorder = recorder) -> None:
        self.app = app
        self.recorder = rec

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or scope.get("method") != "GET":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "") or ""
        if not DEVICE_PATH_RE.match(path):
            await self.app(scope, receive, send)
            return

        device_id = path.rsplit("/", 1)[-1]
        rec = self.recorder.begin(method="GET", path=path, device_id=device_id)
        start_seen = False

        async def recording_send(message: dict[str, Any]) -> None:
            nonlocal start_seen
            mtype = message.get("type")
            if mtype == "http.response.start":
                start_seen = True
                self.recorder.mark_response_start(rec, message.get("status"))
            elif mtype == "http.response.body":
                # 最后一个 body 消息（more_body 缺省/为 False）代表代理已发完答复
                if not message.get("more_body", False):
                    await send(message)
                    self.recorder.mark_sent(rec)
                    return
            await send(message)

        try:
            await self.app(scope, receive, recording_send)
        except asyncio.CancelledError:
            # 进程关闭/客户端断连导致的取消：保留现状（分类时按在途/超时处理）
            raise
        except Exception as exc:  # noqa: BLE001
            self.recorder.mark_error(rec, exc)
            if not start_seen:
                # 内层未能发出任何响应（理论上设备端点总会返回 200/504）：
                # 让外层 ServerErrorMiddleware 照常产生 500
                raise
            # 响应已开始但流出错：不重复抛出，避免中间件栈二次异常
            return


router = APIRouter(tags=["ops"])


def _first_param(query_params: Any, names: tuple[str, ...]) -> str | None:
    for name in names:
        value = query_params.get(name)
        if value is not None and str(value).strip() != "":
            return value
    return None


@router.get("/ops/on-time")
@router.get("/ops/ontime")
@router.get("/api/ops/on-time")
@router.get("/_internal/on-time")
async def ops_on_time(request: Request) -> JSONResponse:
    """运维按时率判定。

    查询参数（主名 + 兼容别名）：

    - ``start`` / ``start_time`` / ``from`` / ``begin`` / ``since``：窗口起点 UTC 整秒（含）
    - ``end``   / ``end_time``   / ``to`` / ``until``：窗口终点 UTC 整秒（不含）
    - ``target`` / ``target_rate`` / ``target_pct`` / ``rate`` / ``sla``：
      目标按时率，0~1 小数或百分数，默认 0.95
    """
    q = request.query_params
    start_raw = _first_param(q, ("start", "start_time", "from", "begin", "since"))
    end_raw = _first_param(q, ("end", "end_time", "to", "until"))
    target_raw = _first_param(
        q, ("target", "target_rate", "target_pct", "rate", "sla")
    )

    try:
        start = parse_window_second(start_raw, "start")
        end = parse_window_second(end_raw, "end")
        target = parse_target(target_raw)
    except OpsParamError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if start >= end:
        raise HTTPException(
            status_code=400,
            detail=f"窗口要求 start < end，收到 start={start} ({iso_utc(start)})、"
                   f"end={end} ({iso_utc(end)})",
        )

    now_wall = time.time()
    problems = recorder.coverage_problems(start, now_wall)
    if problems:
        earliest = max(int(math.floor(recorder.started_at_wall)),
                       int(math.floor(now_wall - RETENTION_SECONDS)))
        payload = {
            "ok": False,
            "coverage": "insufficient",
            "coverage_reasons": problems,
            "verdict": "coverage_insufficient",
            "status": "coverage_insufficient",
            "verdict_zh": VERDICT_ZH["coverage_insufficient"],
            "alarm": False,
            "window": {
                "start": start,
                "end": end,
                "start_utc": iso_utc(start),
                "end_utc": iso_utc(end),
            },
            "server_time": round(now_wall, 3),
            "server_time_utc": iso_utc(now_wall),
            "started_at": round(recorder.started_at_wall, 3),
            "started_at_utc": iso_utc(recorder.started_at_wall),
            "retention_seconds": RETENTION_SECONDS,
            "earliest_covered_start": earliest,
            "earliest_covered_start_utc": iso_utc(earliest),
            "counts": None,
            "total": None,
            "on_time": None,
            "missed": None,
            "pending": None,
            "message": (
                "所查时段未能被代理完整覆盖："
                + ("窗口起点早于本次进程启动时刻；" if "before_startup" in problems else "")
                + ("窗口起点超出最近 5 分钟保留范围；" if "outside_retention" in problems else "")
                + f"请把 start 调整到不早于 {iso_utc(earliest)}（UTC）后重试。"
            ),
        }
        # 覆盖不足是一种"可报告的判定结果"而非请求语法错误：返回 200 + 显式标记，
        # 便于值班大屏/轮询脚本统一解析；调用方也可按 coverage 字段分支处理。
        return JSONResponse(status_code=200, content=payload)

    payload = recorder.evaluate(start, end, target, now_wall=now_wall)
    payload["ok"] = True
    return JSONResponse(status_code=200, content=payload)


@router.get("/ops/meta")
async def ops_meta() -> dict[str, Any]:
    """运维 API 元信息：时钟、启动时刻、保留/时限配置、当前记录量。"""
    now_wall = time.time()
    recorder.prune(now_wall)
    return {
        "service": "device-status-proxy",
        "timezone": "UTC",
        "server_time": round(now_wall, 3),
        "server_time_utc": iso_utc(now_wall),
        "started_at": round(recorder.started_at_wall, 3),
        "started_at_utc": iso_utc(recorder.started_at_wall),
        "uptime_seconds": round(now_wall - recorder.started_at_wall, 1),
        "on_time_deadline_seconds": ON_TIME_SECONDS,
        "retention_seconds": RETENTION_SECONDS,
        "default_target_rate": float(DEFAULT_TARGET),
        "device_requests_accepted_total": recorder.device_requests_total,
        "records_retained": len(recorder._records),
        "endpoints": {
            "on_time": "/ops/on-time?start=<utc_epoch_second>&end=<utc_epoch_second>"
                       "&target=<0..1-or-percent>",
            "on_time_aliases": ["/ops/ontime", "/api/ops/on-time",
                                "/_internal/on-time"],
            "records": "/ops/records?limit=100",
            "records_alias": "/_internal/ops-records",
            "meta": "/ops/meta",
        },
    }


@router.get("/ops/records")
@router.get("/_internal/ops-records")
async def ops_records(request: Request) -> dict[str, Any]:
    """最近设备请求记录及实时分类（调试/自测用），按接单顺序返回最近 limit 条。"""
    try:
        limit = int(request.query_params.get("limit", "100"))
    except ValueError:
        raise HTTPException(status_code=400, detail="limit 必须是整数")
    limit = max(1, min(limit, 1000))
    recorder.prune()
    return {
        "records": recorder.list_records(limit),
        "retention_seconds": RETENTION_SECONDS,
        "on_time_deadline_seconds": ON_TIME_SECONDS,
    }
