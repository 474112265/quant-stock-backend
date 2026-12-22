"""服务端数据清理服务

清理超出存储保留时间的文件缓存数据。
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta
from pathlib import Path

from core.cache import CACHE_DIR


def cleanup_server_data(retention_days: int) -> dict:
    """清理服务端过期缓存数据

    Args:
        retention_days: 保留天数（仅保留最近 N 天的数据）

    Returns:
        清理结果日志
    """
    cutoff_ts = int((datetime.now() - timedelta(days=retention_days)).timestamp() * 1000)
    removed_count = 0
    total_count = 0
    errors = []

    # 清理 L2 文件缓存（.cache 目录下的 JSON 文件）
    if CACHE_DIR.exists():
        for f in CACHE_DIR.glob("*.json"):
            total_count += 1
            try:
                raw = f.read_text(encoding="utf-8")
                entry = json.loads(raw)
                expire_at = entry.get("expireAt", 0)
                # 如果文件已过期 或 创建时间早于保留截止时间，则删除
                file_mtime = int(f.stat().st_mtime * 1000)
                if expire_at < int(time.time() * 1000) or file_mtime < cutoff_ts:
                    f.unlink(missing_ok=True)
                    removed_count += 1
            except Exception as e:
                errors.append(f"{f.name}: {e}")

    # 清理 L1 内存缓存
    try:
        from core.cache import cache_manager
        # 清理过期的 L1 条目
        now_ms = int(time.time() * 1000)
        expired_keys = [
            k for k, v in cache_manager.l1.items()
            if v.expire_at < now_ms
        ]
        for k in expired_keys:
            cache_manager.l1.pop(k, None)
    except Exception:
        pass

    return {
        "retentionDays": retention_days,
        "totalCacheFiles": total_count,
        "removedFiles": removed_count,
        "errors": errors,
        "cleanedAt": datetime.now().isoformat(),
    }
