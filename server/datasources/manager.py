"""数据源管理器 - 优先级调度 + 多级缓存"""
from __future__ import annotations

import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from core.cache import TTL_STRATEGY, cache_manager
from core.helpers import parse_stock_code
from core.types import (
    DataSourceInfo,
    DataSourceStatus,
    Finance,
    GrayMarketData,
    IndexQuote,
    KLine,
    LimitUpStock,
    MarketTemperature,
    MinuteData,
    MoneyFlow,
    RequestResult,
    Sector,
    SectorDetail,
    SectorStock,
    Stock,
    StockQuote,
)
from datasources.base import DataSource
from datasources.eastmoney import EastMoneyDataSource
from datasources.hybrid import HybridDataSource
from datasources.netease import NeteaseDataSource
from datasources.sina import SinaDataSource
from datasources.tencent import TencentDataSource

MethodName = str

SOURCE_META: Dict[str, Dict[str, Any]] = {
    "hybrid": {
        "displayName": "混合数据源",
        "rateLimit": "智能切换",
        "apis": ["行情", "K线", "分时", "财务", "资金流", "板块", "龙虎榜", "暗盘"],
    },
    "eastmoney": {
        "displayName": "东方财富",
        "rateLimit": "5次/秒",
        "apis": ["行情", "K线", "财务", "资金流", "板块"],
    },
    "sina": {
        "displayName": "新浪财经",
        "rateLimit": "10次/秒",
        "apis": ["行情", "K线", "分时"],
    },
    "tencent": {
        "displayName": "腾讯财经",
        "rateLimit": "10次/秒",
        "apis": ["行情", "K线", "分时"],
    },
    "netease": {
        "displayName": "网易财经",
        "rateLimit": "5次/秒",
        "apis": ["行情", "K线"],
    },
}


def _build_method_cache() -> Dict[str, Dict[str, Any]]:
    """方法对应的缓存配置(14 方法)

    注意:键名使用 snake_case 与 DataSource 实例方法名一致
    """
    return {
        "get_quote": {
            "ttl": TTL_STRATEGY["quote"],
            "level": "memory",
            "key": lambda a: f"quote:{parse_stock_code(a[0])}",
        },
        "get_kline": {
            "ttl": TTL_STRATEGY["kline"],
            "level": "memory",
            "key": lambda a: f"kline:{parse_stock_code(a[0])}:{a[1]}",
        },
        "get_minute": {
            "ttl": TTL_STRATEGY["minute"],
            "level": "memory",
            "key": lambda a: f"minute:{parse_stock_code(a[0])}",
        },
        "get_finance": {
            "ttl": TTL_STRATEGY["finance"],
            "level": "memory",
            "key": lambda a: f"finance:{parse_stock_code(a[0])}",
        },
        "get_money_flow": {
            "ttl": TTL_STRATEGY["moneyflow"],
            "level": "memory",
            "key": lambda a: f"flow:{parse_stock_code(a[0])}",
        },
        "get_sector_list": {
            "ttl": TTL_STRATEGY["sector"],
            "level": "memory",
            "key": lambda a: "sector:list",
        },
        "get_sector_detail": {
            "ttl": TTL_STRATEGY["sector"],
            "level": "memory",
            "key": lambda a: f"sector:detail:{a[0]}",
        },
        "get_sector_money_flow": {
            "ttl": TTL_STRATEGY["sector"],
            "level": "memory",
            "key": lambda a: "sector:flow",
        },
        "get_market_temperature": {
            "ttl": TTL_STRATEGY["temperature"],
            "level": "memory",
            "key": lambda a: "market:temp",
        },
        "get_index_quotes": {
            "ttl": TTL_STRATEGY["index"],
            "level": "memory",
            "key": lambda a: "index:quotes",
        },
        "get_stock_list": {
            "ttl": TTL_STRATEGY["stockList"],
            "level": "memory",
            "key": lambda a: "stock:list",
        },
        "get_limit_up_pool": {
            "ttl": TTL_STRATEGY["quote"],
            "level": "memory",
            "key": lambda a: f"limitup:pool:{a[0] or 'today'}",
        },
        "get_gray_market_list": {
            "ttl": TTL_STRATEGY["moneyflow"],
            "level": "memory",
            "key": lambda a: "graymarket:list",
        },
        "get_sector_stocks": {
            "ttl": TTL_STRATEGY["sector"],
            "level": "memory",
            "key": lambda a: f"sector:stocks:{a[0]}",
        },
    }


METHOD_CACHE = _build_method_cache()

# 返回值为列表的接口:空列表视为该源失败,需回退到下一数据源
LIST_METHODS = {
    "get_sector_list",
    "get_sector_money_flow",
    "get_limit_up_pool",
    "get_index_quotes",
    "get_stock_list",
    "get_sector_stocks",
    "get_gray_market_list",
    "get_kline",
    "get_minute",
    "get_money_flow",
}


class DataSourceManager:
    """数据源管理器"""

    def __init__(self):
        self._sources: List[DataSource] = [
            HybridDataSource(0),
            EastMoneyDataSource(1),
            SinaDataSource(2),
            TencentDataSource(3),
            NeteaseDataSource(4),
        ]
        self.last_used_source = "hybrid"

    def _ordered(self) -> List[DataSource]:
        # 跳过被标记为不可用的源;但若全部源都不可用,仍返回全部(兜底,避免全灭死锁)
        available = [s for s in self._sources if s.enabled and s.available]
        if not available:
            return sorted(
                [s for s in self._sources if s.enabled],
                key=lambda s: s.priority,
            )
        return sorted(available, key=lambda s: s.priority)

    def _sanity_check(self, method: str, data) -> None:
        """轻量运行时一致性校验:不通过则视为该源失败,抛出以继续回退"""
        if method in ("get_sector_list", "get_sector_money_flow"):
            if not isinstance(data, list) or len(data) < 20:
                raise Exception(f"{method}: sanity fail, count={len(data) if isinstance(data, list) else 'n/a'}")
        elif method == "get_market_temperature":
            total = (getattr(data, "up_count", 0) or 0) + (getattr(data, "down_count", 0) or 0) + (getattr(data, "flat_count", 0) or 0)
            if total < 100:
                raise Exception(f"get_market_temperature: sanity fail, total={total}")
            if not (0 <= (getattr(data, "score", 0) or 0) <= 100):
                raise Exception(f"get_market_temperature: sanity fail, score={getattr(data, 'score', None)}")
        elif method == "get_index_quotes":
            if not isinstance(data, list) or len(data) < 3:
                raise Exception(f"get_index_quotes: sanity fail, count={len(data) if isinstance(data, list) else 'n/a'}")
            for it in data:
                if not (getattr(it, "price", 0) or 0) > 0:
                    raise Exception("get_index_quotes: sanity fail, price<=0")
        # get_limit_up_pool 涨停数可合法为 0,跳过校验

    async def request(self, method: str, *args) -> RequestResult:
        start = time.perf_counter()
        cfg = METHOD_CACHE[method]
        cache_key = cfg["key"](list(args))
        cached = await cache_manager.get(cache_key, cfg["level"])
        if cached is not None:
            return RequestResult(
                data=cached,
                source=self.last_used_source,
                cache_hit=True,
                cost_ms=round((time.perf_counter() - start) * 1000),
            )
        ordered = self._ordered()
        last_err: Optional[Exception] = None
        for src in ordered:
            try:
                fn = getattr(src, method)
                data = await fn(*args)
                # 空结果判据:None 或(列表类接口空列表)视为该源失败,继续下一源
                if data is None:
                    last_err = Exception(f"{src.name}: returned None")
                    src.last_error = str(last_err)
                    continue
                if method in LIST_METHODS and isinstance(data, list) and len(data) == 0:
                    last_err = Exception(f"{src.name}: empty result")
                    src.last_error = str(last_err)
                    continue
                # 成功返回前做一致性校验,不通过则视为失败继续回退
                self._sanity_check(method, data)
                src.available = True
                src._clear_error()
                self.last_used_source = src.name
                await cache_manager.set(cache_key, data, cfg["ttl"], cfg["level"])
                return RequestResult(
                    data=data,
                    source=src.name,
                    cache_hit=False,
                    cost_ms=round((time.perf_counter() - start) * 1000),
                )
            except Exception as e:
                last_err = e
                src.last_error = str(e)
        raise last_err or Exception(f"all sources failed for {method}")

    # 类型化包装
    async def get_stock_list(self) -> RequestResult[List[Stock]]:
        return await self.request("get_stock_list")

    async def get_quote(self, code: str) -> RequestResult[StockQuote]:
        return await self.request("get_quote", code)

    async def get_kline(self, code: str, days: int) -> RequestResult[List[KLine]]:
        return await self.request("get_kline", code, days)

    async def get_minute(self, code: str) -> RequestResult[List[MinuteData]]:
        return await self.request("get_minute", code)

    async def get_finance(self, code: str) -> RequestResult[Finance]:
        return await self.request("get_finance", code)

    async def get_money_flow(self, code: str) -> RequestResult[List[MoneyFlow]]:
        return await self.request("get_money_flow", code)

    async def get_sector_list(self) -> RequestResult[List[Sector]]:
        return await self.request("get_sector_list")

    async def get_sector_detail(self, id: str) -> RequestResult[SectorDetail]:
        return await self.request("get_sector_detail", id)

    async def get_sector_money_flow(self) -> RequestResult[List[Sector]]:
        return await self.request("get_sector_money_flow")

    async def get_market_temperature(self) -> RequestResult[MarketTemperature]:
        return await self.request("get_market_temperature")

    async def get_index_quotes(self) -> RequestResult[List[IndexQuote]]:
        return await self.request("get_index_quotes")

    async def get_limit_up_pool(self, date: Optional[str] = None) -> RequestResult[List[LimitUpStock]]:
        return await self.request("get_limit_up_pool", date)

    async def get_gray_market_list(self) -> RequestResult[List[GrayMarketData]]:
        return await self.request("get_gray_market_list")

    async def get_sector_stocks(self, id: str) -> RequestResult[List[SectorStock]]:
        return await self.request("get_sector_stocks", id)

    async def get_gray_market(self, code: str) -> RequestResult[Optional[GrayMarketData]]:
        """null 是合法业务结果(股票不在榜单),不走通用 request"""
        start = time.perf_counter()
        cache_key = f"graymarket:{parse_stock_code(code)}"
        cached = await cache_manager.get(cache_key, "memory")
        if cached is not None:
            return RequestResult(
                data=cached,
                source=self.last_used_source,
                cache_hit=True,
                cost_ms=round((time.perf_counter() - start) * 1000),
            )
        ordered = self._ordered()
        last_err: Optional[Exception] = None
        for src in ordered:
            try:
                data = await src.get_gray_market(code)
                # null 是合法业务结果
                self.last_used_source = src.name
                await cache_manager.set(cache_key, data, TTL_STRATEGY["moneyflow"], "memory")
                return RequestResult(
                    data=data,
                    source=src.name,
                    cache_hit=False,
                    cost_ms=round((time.perf_counter() - start) * 1000),
                )
            except Exception as e:
                last_err = e
                src.last_error = str(e)
        raise last_err or Exception("all sources failed for getGrayMarket")

    def set_priority(self, name: str, priority: int) -> None:
        for s in self._sources:
            if s.name == name:
                s.priority = priority
                return

    def switch_primary(self, name: str) -> bool:
        src = next((s for s in self._sources if s.name == name), None)
        if not src:
            return False
        min_p = min(s.priority for s in self._sources)
        src.priority = min_p - 1
        return True

    def get_source(self, name: str) -> Optional[DataSource]:
        return next((s for s in self._sources if s.name == name), None)

    def get_info(self) -> List[DataSourceInfo]:
        ordered = self._ordered()
        primary = ordered[0] if ordered else None
        out: List[DataSourceInfo] = []
        for s in self._sources:
            meta = SOURCE_META.get(s.name, {"displayName": s.name, "rateLimit": "-", "apis": []})
            if not s.enabled:
                status = DataSourceStatus.OFFLINE
            elif s.available:
                status = DataSourceStatus.ONLINE
            else:
                status = DataSourceStatus.WARNING
            out.append(
                DataSourceInfo(
                    name=s.name,
                    display_name=meta["displayName"],
                    status=status,
                    priority=s.priority,
                    latency=s.latency_ms,
                    rate_limit=meta["rateLimit"],
                    apis=meta["apis"],
                    is_primary=(primary is not None and s.name == primary.name),
                    error_rate=1 if s.last_error else 0,
                    enabled=s.enabled,
                    available=s.available,
                    latency_ms=s.latency_ms,
                    last_error=s.last_error,
                )
            )
        return out

    async def health_check_all(self) -> List[DataSourceInfo]:
        import asyncio

        await asyncio.gather(*[s.health_check() for s in self._sources], return_exceptions=True)
        return self.get_info()


dataSourceManager = DataSourceManager()  # PascalCase,与 TS 一致
data_source_manager = dataSourceManager  # snake_case 别名
