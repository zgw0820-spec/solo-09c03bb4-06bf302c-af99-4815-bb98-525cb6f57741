"""备路全局在途名额（信号量）。

- 进程级全局上限，所有请求共享；
- 名额在"本地回源结束"时才释放：即备路请求拿到完整结果、失败或被超时取消之后，
  而不是客户端已经从主路拿到结果的时候；
- 名额用完时不阻塞主路，主路照常查询（调用方决定是否等待名额）。
"""
from __future__ import annotations

import asyncio
import contextlib
import time


class BackupSlotLimiter:
    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._sem = asyncio.Semaphore(limit)
        self.inflight = 0   # 已拿到名额、回源进行中
        self.waiting = 0    # 等待名额的补发请求
        self._lock = asyncio.Lock()
        # 观测用：最近一次名额耗尽的时间戳与累计次数
        self.last_exhausted_at: float | None = None
        self.exhausted_events = 0

    @contextlib.asynccontextmanager
    async def acquire_slot(self):
        async with self._lock:
            if self.inflight >= self._limit:
                self.last_exhausted_at = time.time()
                self.exhausted_events += 1
            self.waiting += 1
        try:
            await self._sem.acquire()
        except BaseException:
            # 等待期间被超时取消：退出等待队列
            async with self._lock:
                self.waiting -= 1
            raise
        try:
            async with self._lock:
                self.waiting -= 1
                self.inflight += 1
            yield
        finally:
            async with self._lock:
                self.inflight -= 1
            self._sem.release()

    def stats(self) -> dict:
        return {
            "limit": self._limit,
            "inflight": self.inflight,
            "waiting": self.waiting,
            "last_exhausted_at": self.last_exhausted_at,
            "exhausted_events": self.exhausted_events,
        }
