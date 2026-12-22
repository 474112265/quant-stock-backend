"""数据源抽象基类"""
from __future__ import annotations

import time
from abc import ABC, abstractmethod
from typing import List, Optional

from core.types import (
    Finance,
    GrayMarketData,
    IndexQuote,
    KLine,
    LimitUpStock,
    MarketTemperature,
    MinuteData,
    MoneyFlow,
    Sector,
    SectorDetail,
    SectorStock,
    Stock,
    StockQuote,
)


class DataSource(ABC):
    """数据源抽象基类 - 提供超时与错误记录机制"""

    name: str = ""
    priority: int
    enabled: bool = True
    latency_ms: int = 0
    last_error: Optional[str] = None
    available: bool = True

    def __init__(self, priority: int):
        self.priority = priority

    def _record_latency(self, start: float) -> None:
        self.latency_ms = round((time.perf_counter() - start) * 1000)

    def _mark_error(self, e: Exception) -> None:
        self.last_error = str(e) or e.__class__.__name__

    def _clear_error(self) -> None:
        self.last_error = None

    @abstractmethod
    async def get_quote(self, code: str) -> StockQuote: ...

    @abstractmethod
    async def get_kline(self, code: str, days: int) -> List[KLine]: ...

    @abstractmethod
    async def get_minute(self, code: str) -> List[MinuteData]: ...

    @abstractmethod
    async def get_finance(self, code: str) -> Finance: ...

    @abstractmethod
    async def get_money_flow(self, code: str) -> List[MoneyFlow]: ...

    @abstractmethod
    async def get_sector_list(self) -> List[Sector]: ...

    @abstractmethod
    async def get_sector_detail(self, id: str) -> SectorDetail: ...

    @abstractmethod
    async def get_sector_money_flow(self) -> List[Sector]: ...

    @abstractmethod
    async def get_market_temperature(self) -> MarketTemperature: ...

    @abstractmethod
    async def get_index_quotes(self) -> List[IndexQuote]: ...

    @abstractmethod
    async def get_stock_list(self) -> List[Stock]: ...

    @abstractmethod
    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]: ...

    @abstractmethod
    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]: ...

    @abstractmethod
    async def get_gray_market_list(self) -> List[GrayMarketData]: ...

    @abstractmethod
    async def get_sector_stocks(self, id: str) -> List[SectorStock]: ...

    @abstractmethod
    async def health_check(self) -> bool: ...
