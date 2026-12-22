"""两级缓存:L1 内存 LRU + L2 文件"""
from __future__ import annotations

import base64
import json
import os
import time
from pathlib import Path
from typing import Any, Optional

from cachetools import LRUCache

from .types import CacheLevel

CACHE_DIR = Path(__file__).resolve().parent.parent / ".cache"
try:
    CACHE_DIR.mkdir(exist_ok=True)
except Exception:
    pass


class CacheEntry:
    def __init__(self, value: Any, expire_at: int):
        self.value = value
        self.expire_at = expire_at  # ms timestamp


class CacheManager:
    """两级缓存:L1 内存 LRU + L2 文件"""

    def __init__(self):
        # 不使用 cachetools 的 TTL,自管理 expireAt
        self.l1: LRUCache = LRUCache(maxsize=1000)

    def _file_path(self, key: str) -> Path:
        safe = base64.b64encode(key.encode('utf-8')).decode('ascii')
        safe = safe.replace('+', '_').replace('/', '_').replace('=', '_')
        return CACHE_DIR / f"{safe}.json"

    async def get(self, key: str, level: str = "memory") -> Any:
        # L1
        hit = self.l1.get(key)
        if hit is not None:
            if hit.expire_at > int(time.time() * 1000):
                return hit.value
            self.l1.pop(key, None)
        if level == "memory":
            return None
        # L2 文件
        try:
            f = self._file_path(key)
            if not f.exists():
                return None
            raw = f.read_text(encoding='utf-8')
            entry = json.loads(raw)
            expire_at = entry.get('expireAt', 0)
            if expire_at > int(time.time() * 1000):
                # 回填 L1
                self.l1[key] = CacheEntry(entry['value'], expire_at)
                return entry['value']
            try:
                f.unlink(missing_ok=True)
            except Exception:
                pass
        except Exception:
            pass
        return None

    async def set(self, key: str, value: Any, ttl_sec: float, level: str = "memory") -> None:
        expire_at = int(time.time() * 1000 + ttl_sec * 1000)
        self.l1[key] = CacheEntry(value, expire_at)
        if level in ('file', 'both'):
            try:
                f = self._file_path(key)
                payload = {'value': value, 'expireAt': expire_at}
                f.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding='utf-8')
            except Exception:
                pass

    async def delete(self, key: str) -> None:
        self.l1.pop(key, None)
        try:
            self._file_path(key).unlink(missing_ok=True)
        except Exception:
            pass

    async def clear(self) -> None:
        self.l1.clear()
        if not CACHE_DIR.exists():
            return
        for f in CACHE_DIR.glob("*.json"):
            try:
                f.unlink()
            except Exception:
                pass


cache_manager = CacheManager()


# TTL 策略(秒) - 与原 TS 项目一致
TTL_STRATEGY = {
    'quote': 3,
    'kline': 3600,
    'minute': 5,
    'finance': 86400,
    'moneyflow': 5,
    'sector': 60,
    'stockList': 60,
    'index': 3,
    'temperature': 60,
    'selectResult': 30,
    'backtest': 300,
}
