"""混合数据源 - 根据接口特性选择最合适的数据源"""
from __future__ import annotations

import time
from typing import Any, List, Optional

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
from datasources.base import DataSource
from datasources.eastmoney import EastMoneyDataSource
from datasources.netease import NeteaseDataSource
from datasources.sina import SinaDataSource
from datasources.tencent import TencentDataSource


class CandidateConfig:
    """每个接口的候选源名称列表"""

    def __init__(self):
        self.quote = ["tencent", "sina", "netease", "eastmoney"]
        self.kline = ["tencent", "sina", "netease", "eastmoney"]
        self.minute = ["tencent", "sina", "eastmoney"]
        self.finance = ["eastmoney", "sina"]
        self.moneyflow = ["eastmoney"]
        self.sector_list = ["eastmoney", "sina"]
        self.sector_detail = ["eastmoney", "sina"]
        self.sector_money_flow = ["eastmoney"]
        self.sector_stocks = ["eastmoney", "sina"]
        self.market_temperature = ["eastmoney", "sina", "tencent"]
        self.index_quotes = ["tencent", "eastmoney"]
        self.stock_list = ["sina", "eastmoney"]
        self.limit_up_pool = ["eastmoney", "sina"]
        self.gray_market = ["eastmoney"]
        self.gray_market_list = ["eastmoney"]


class HybridDataSource(DataSource):
    """混合数据源 - 通过组合现有 4 个数据源的能力"""

    name = "hybrid"

    def __init__(self, priority: int = 0):
        super().__init__(priority)
        self._tencent = TencentDataSource(1)
        self._sina = SinaDataSource(2)
        self._eastmoney = EastMoneyDataSource(3)
        self._netease = NeteaseDataSource(4)
        self._source_map = {
            "tencent": self._tencent,
            "sina": self._sina,
            "eastmoney": self._eastmoney,
            "netease": self._netease,
        }
        self._candidates = CandidateConfig()

    async def _try_candidates(self, method: str, candidate_names: List[str], *args, **kwargs):
        last_err: Optional[Exception] = None
        for name in candidate_names:
            src = self._source_map.get(name)
            if not src or not src.enabled:
                continue
            try:
                fn = getattr(src, method)
                result = await fn(*args, **kwargs)
                # 空列表视为该候选失败,继续下一候选(避免采信空数据)
                if result is None:
                    last_err = Exception(f"{name}: returned None")
                    src.last_error = str(last_err)
                    continue
                if isinstance(result, list) and len(result) == 0:
                    last_err = Exception(f"{name}: empty result")
                    src.last_error = str(last_err)
                    continue
                self._record_latency(time.perf_counter())
                self._clear_error()
                src.available = True
                src._clear_error()
                return result
            except Exception as e:
                last_err = e
                src.last_error = str(e)
                src.available = False
        err = last_err or Exception(f"hybrid: all candidates failed for {method}")
        self._mark_error(err)
        raise err

    async def get_quote(self, code: str) -> StockQuote:
        return await self._try_candidates("get_quote", self._candidates.quote, code)

    async def get_kline(self, code: str, days: int) -> List[KLine]:
        return await self._try_candidates("get_kline", self._candidates.kline, code, days)

    async def get_minute(self, code: str) -> List[MinuteData]:
        return await self._try_candidates("get_minute", self._candidates.minute, code)

    async def get_finance(self, code: str) -> Finance:
        return await self._try_candidates("get_finance", self._candidates.finance, code)

    async def get_money_flow(self, code: str) -> List[MoneyFlow]:
        return await self._try_candidates("get_money_flow", self._candidates.moneyflow, code)

    async def get_sector_list(self) -> List[Sector]:
        return await self._try_candidates("get_sector_list", self._candidates.sector_list)

    async def get_sector_detail(self, id: str) -> SectorDetail:
        return await self._try_candidates("get_sector_detail", self._candidates.sector_detail, id)

    async def get_sector_money_flow(self) -> List[Sector]:
        return await self._try_candidates(
            "get_sector_money_flow", self._candidates.sector_money_flow
        )

    async def get_sector_stocks(self, id: str) -> List[SectorStock]:
        return await self._try_candidates("get_sector_stocks", self._candidates.sector_stocks, id)

    async def get_market_temperature(self) -> MarketTemperature:
        return await self._try_candidates(
            "get_market_temperature", self._candidates.market_temperature
        )

    async def get_index_quotes(self) -> List[IndexQuote]:
        return await self._try_candidates(
            "get_index_quotes", self._candidates.index_quotes
        )

    async def get_stock_list(self) -> List[Stock]:
        return await self._try_candidates("get_stock_list", self._candidates.stock_list)

    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]:
        return await self._try_candidates(
            "get_limit_up_pool", self._candidates.limit_up_pool, date
        )

    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]:
        # null 对于 grayMarket 是合法业务结果
        try:
            return await self._try_candidates(
                "get_gray_market", self._candidates.gray_market, code
            )
        except Exception:
            return None

    async def get_gray_market_list(self) -> List[GrayMarketData]:
        return await self._try_candidates(
            "get_gray_market_list", self._candidates.gray_market_list
        )

    async def health_check(self) -> bool:
        sources = list(self._source_map.values())
        results = []
        for s in sources:
            try:
                results.append(await s.health_check())
            except Exception:
                results.append(False)
        any_alive = any(results)
        self.available = any_alive
        return any_alive

    def get_single_source_interfaces(self) -> List[str]:
        """返回所有"单源依赖"接口(候选源 < 2)的名称列表"""
        result: List[str] = []
        candidates_dict = {
            "quote": self._candidates.quote,
            "kline": self._candidates.kline,
            "minute": self._candidates.minute,
            "finance": self._candidates.finance,
            "moneyflow": self._candidates.moneyflow,
            "sectorList": self._candidates.sector_list,
            "sectorDetail": self._candidates.sector_detail,
            "sectorMoneyFlow": self._candidates.sector_money_flow,
            "sectorStocks": self._candidates.sector_stocks,
            "marketTemperature": self._candidates.market_temperature,
            "indexQuotes": self._candidates.index_quotes,
            "stockList": self._candidates.stock_list,
            "limitUpPool": self._candidates.limit_up_pool,
            "grayMarket": self._candidates.gray_market,
            "grayMarketList": self._candidates.gray_market_list,
        }
        for key, lst in candidates_dict.items():
            if len(lst) < 2:
                result.append(key)
        return result
