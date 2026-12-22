"""网易财经数据源适配器"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta
from typing import List, Optional

import httpx

from core.async_utils import with_timeout
from core.helpers import get_exchange_prefix, parse_stock_code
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

TIMEOUT = 5.0
QUOTE_URL = "http://api.money.126.net/data/feed/"
HISTORY_URL = "http://quotes.money.163.com/service/chddata.html"
HEADERS = {"Referer": "https://money.163.com", "User-Agent": "Mozilla/5.0"}


def _round2(v: float) -> float:
    return round(v * 100) / 100


class NeteaseDataSource(DataSource):
    name = "netease"

    def __init__(self, priority: int = 4):
        super().__init__(priority)
        self._client = httpx.AsyncClient(timeout=TIMEOUT)

    def _netease_code(self, code: str) -> str:
        c = parse_stock_code(code)
        return f"0{c}" if get_exchange_prefix(c) == "sh" else f"1{c}"

    def _date_str(self, d: datetime) -> str:
        return d.strftime("%Y%m%d")

    def _parse_jsonp(self, raw: str) -> Optional[dict]:
        start = raw.find("{")
        end = raw.rfind("}")
        if start < 0 or end < 0:
            return None
        try:
            return json.loads(raw[start:end + 1])
        except Exception:
            return None

    async def get_quote(self, code: str) -> StockQuote:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(QUOTE_URL + self._netease_code(code), headers=HEADERS, timeout=TIMEOUT),
            TIMEOUT,
        )
        self._record_latency(start)
        data = self._parse_jsonp(res.text)
        key = next(iter(data.keys()), "") if data else ""
        d = (data or {}).get(key) or {}
        if not d:
            raise Exception("netease quote: no data")
        price = float(d.get("price") or d.get("close") or 0)
        pre_close = float(d.get("yestclose") or 0)
        return StockQuote(
            code=parse_stock_code(code),
            name=d.get("name", ""),
            price=price,
            pre_close=pre_close,
            open=float(d.get("open") or 0),
            high=float(d.get("high") or 0),
            low=float(d.get("low") or 0),
            change=_round2(price - pre_close),
            change_percent=_round2(((price - pre_close) / pre_close) * 100) if pre_close else 0.0,
            volume=float(d.get("volume") or 0) / 100,
            amount=float(d.get("turnover") or 0),
            ts=int(time.time() * 1000),
        )

    async def get_kline(self, code: str, days: int) -> List[KLine]:
        start = time.perf_counter()
        end_d = datetime.now()
        start_d = end_d - timedelta(days=days)
        res = await with_timeout(
            self._client.get(
                HISTORY_URL,
                params={
                    "code": self._netease_code(code),
                    "start": self._date_str(start_d),
                    "end": self._date_str(end_d),
                    "fields": "TCLOSE;HIGH;LOW;TOPEN;VOTURNOVER;VATURNOVER",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        text = res.content.decode("gb18030", errors="ignore")
        lines = [l for l in text.split("\n")[1:] if l and l.strip()]
        if not lines:
            raise Exception("netease kline: no data")
        out: List[KLine] = []
        for line in lines:
            cols = [c.strip().strip('"') for c in line.split(",")]
            if len(cols) < 7:
                continue
            raw_date = cols[0]
            date = raw_date if "-" in raw_date else f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}"
            out.append(
                KLine(
                    code=parse_stock_code(code),
                    date=date,
                    open=float(cols[4]) if cols[4] else 0.0,
                    close=float(cols[1]) if cols[1] else 0.0,
                    high=float(cols[2]) if cols[2] else 0.0,
                    low=float(cols[3]) if cols[3] else 0.0,
                    volume=float(cols[5]) / 100 if cols[5] else 0.0,
                    amount=float(cols[6]) if cols[6] else 0.0,
                )
            )
        out.reverse()
        return out

    async def get_minute(self, code: str) -> List[MinuteData]:
        raise Exception("netease: not supported")

    async def get_finance(self, code: str) -> Finance:
        raise Exception("netease: not supported")

    async def get_money_flow(self, code: str) -> List[MoneyFlow]:
        raise Exception("netease: not supported")

    async def get_sector_list(self) -> List[Sector]:
        raise Exception("netease: not supported")

    async def get_sector_detail(self, id: str) -> SectorDetail:
        raise Exception("netease: not supported")

    async def get_sector_money_flow(self) -> List[Sector]:
        raise Exception("netease: not supported")

    async def get_market_temperature(self) -> MarketTemperature:
        raise Exception("netease: not supported")

    async def get_index_quotes(self) -> List[IndexQuote]:
        raise Exception("netease: not supported")

    async def get_stock_list(self) -> List[Stock]:
        raise Exception("netease: not supported")

    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]:
        raise Exception("netease: not supported")

    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]:
        raise Exception("netease: not supported")

    async def get_gray_market_list(self) -> List[GrayMarketData]:
        raise Exception("netease: not supported")

    async def get_sector_stocks(self, id: str) -> List[SectorStock]:
        raise Exception("netease: not supported")

    async def health_check(self) -> bool:
        try:
            await with_timeout(
                self._client.get(
                    HISTORY_URL,
                    params={"code": "0600000", "start": "20250101", "end": "20250102"},
                    headers=HEADERS,
                    timeout=3.0,
                ),
                3.0,
            )
            self.available = True
            self._clear_error()
            return True
        except Exception as e:
            self.available = False
            self._mark_error(e)
            return False
