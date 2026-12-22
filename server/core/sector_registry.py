"""板块 ID→名称 共享注册表

eastmoney 成功解析板块列表时把 (id, name) 写入此处;
sina 在识别东财 BK 前缀板块 id 时读取这里以获得真实板块名,从而兼容 BK 前缀。

线程安全要求低(asyncio 单线程事件循环),仅加一个容量上限以防字典无限增长。
"""
from __future__ import annotations

from typing import Dict, Iterable, Optional, Tuple

# 容量上限:超出时清空重填,避免长期运行内存泄漏
_MAX_ENTRIES = 2000

_SECTOR_ID_NAME: Dict[str, str] = {}


def register(id_: str, name: str) -> None:
    """注册单个板块 id→名称映射"""
    if not id_:
        return
    if len(_SECTOR_ID_NAME) >= _MAX_ENTRIES:
        _SECTOR_ID_NAME.clear()
    _SECTOR_ID_NAME[id_] = name


def lookup(id_: str) -> Optional[str]:
    """按板块 id 查询名称,不存在返回 None"""
    return _SECTOR_ID_NAME.get(id_)


def bulk_register(pairs: Iterable[Tuple[str, str]]) -> None:
    """批量注册 (id, name) 元组序列"""
    for sid, name in pairs:
        if sid:
            register(sid, name)


class _SectorRegistry:
    """对象式外观,便于 `from core.sector_registry import sector_registry` 后
    以 sector_registry.lookup(id) / sector_registry.bulk_register(...) 风格调用"""

    register = staticmethod(register)
    lookup = staticmethod(lookup)
    bulk_register = staticmethod(bulk_register)


sector_registry = _SectorRegistry()
