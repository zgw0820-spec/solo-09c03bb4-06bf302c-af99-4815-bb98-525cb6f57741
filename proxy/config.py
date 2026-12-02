"""代理配置：全部可通过环境变量覆盖。"""
from __future__ import annotations

import os


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, default))


# 两路共用、从接单起算的总时限（秒）
TOTAL_TIMEOUT = _float("PROXY_TOTAL_TIMEOUT", 3.0)

# 主路等待时间：超过它主路还没收完，有名额就补发备路（秒）
PRIMARY_WAIT = _float("PROXY_PRIMARY_WAIT", 1.0)

# 备路全局在途上限
BACKUP_MAX_INFLIGHT = _int("PROXY_BACKUP_MAX_INFLIGHT", 2)

# 单次回源 HTTP 超时（秒），给得比总时限略宽，真正的时限由 deadline 控制
UPSTREAM_HTTP_TIMEOUT = _float("PROXY_UPSTREAM_HTTP_TIMEOUT", 10.0)

# ---- 运维按时率 API（/ops/on-time）----

# 按时时限：接单后多少秒内由代理发完有效 200 算按时（需求口径固定 1.5s）
OPS_ON_TIME_SECONDS = _float("PROXY_OPS_ON_TIME_SECONDS", 1.5)

# 运维记录保留时长（秒）：只保留最近 5 分钟
OPS_RETENTION_SECONDS = _float("PROXY_OPS_RETENTION_SECONDS", 300.0)

# 运维记录条数硬上限（防止异常流量下内存无限增长）
OPS_MAX_RECORDS = _int("PROXY_OPS_MAX_RECORDS", 20000)

# 运维 API 未显式传 target 时的默认目标按时率（小数）
OPS_DEFAULT_TARGET = _float("PROXY_OPS_DEFAULT_TARGET", 0.95)

PRIMARY_URL = os.getenv("PRIMARY_URL", "http://primary:8000")
BACKUP_URL = os.getenv("BACKUP_URL", "http://backup:8000")

# 本地无 Docker 直跑时的默认值
if os.getenv("PRIMARY_URL") is None and os.path.exists("/.dockerenv") is False:
    PRIMARY_URL = "http://127.0.0.1:8001"
    BACKUP_URL = "http://127.0.0.1:8002"
