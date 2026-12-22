"""async 工具:超时 + 并发限制器"""
from __future__ import annotations

import asyncio
from typing import Awaitable, Callable, List, Optional, TypeVar

T = TypeVar('T')
R = TypeVar('R')


async def with_timeout(coro: Awaitable, timeout_s: float):
    """超时包装"""
    return await asyncio.wait_for(coro, timeout=timeout_s)


async def map_limit(items: List[T], limit: int, fn: Callable[[T], Awaitable[R]]) -> List[R]:
    """并发限制器(失败留 None,与原 mapLimit 实现一致)"""
    results: List[Optional[R]] = [None] * len(items)  # type: ignore[assignment]
    idx = 0
    sem = asyncio.Semaphore(limit)

    async def worker():
        nonlocal idx
        while idx < len(items):
            i = idx
            idx += 1
            async with sem:
                try:
                    results[i] = await fn(items[i])
                except Exception:
                    results[i] = None

    if not items:
        return []
    workers_count = min(limit, len(items))
    await asyncio.gather(*[worker() for _ in range(workers_count)])
    return results  # type: ignore[return-value]
