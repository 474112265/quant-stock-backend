"""腾讯财经数据源适配器"""
from __future__ import annotations

import re
import time
from typing import List, Optional

import httpx

from core.async_utils import with_timeout
from core.helpers import format_stock_code, parse_stock_code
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
QUOTE_URL = "https://qt.gtimg.cn/q="
KLINE_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
MINUTE_URL = "https://web.ifzq.gtimg.cn/appstock/app/minute/query"
HEADERS = {"Referer": "https://gu.qq.com", "User-Agent": "Mozilla/5.0"}


def _round2(v: float) -> float:
    return round(v * 100) / 100


class TencentDataSource(DataSource):
    name = "tencent"

    def __init__(self, priority: int = 3):
        super().__init__(priority)
        self._client = httpx.AsyncClient(timeout=TIMEOUT)

    async def get_quote(self, code: str) -> StockQuote:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(QUOTE_URL + format_stock_code(code), headers=HEADERS, timeout=TIMEOUT),
            TIMEOUT,
        )
        self._record_latency(start)
        body = res.content.decode("gb18030", errors="ignore")
        m = re.search(r'="([^"]*)"', body)
        if not m or not m.group(1):
            raise Exception("tencent quote: no data")
        p = m.group(1).split("~")
        price = float(p[3]) if len(p) > 3 and p[3] else 0.0
        pre_close = float(p[4]) if len(p) > 4 and p[4] else 0.0
        return StockQuote(
            code=parse_stock_code(code),
            name=p[1] if len(p) > 1 else "",
            price=price,
            pre_close=pre_close,
            open=float(p[5]) if len(p) > 5 and p[5] else 0.0,
            high=float(p[33]) if len(p) > 33 and p[33] else 0.0,
            low=float(p[34]) if len(p) > 34 and p[34] else 0.0,
            change=_round2(price - pre_close),
            change_percent=float(p[32]) if len(p) > 32 and p[32] else 0.0,
            volume=float(p[6]) if len(p) > 6 and p[6] else 0.0,
            amount=(float(p[37]) * 10000) if len(p) > 37 and p[37] else 0.0,
            turnover=float(p[38]) if len(p) > 38 and p[38] else 0.0,
            market_cap=(float(p[45]) * 1e8) if len(p) > 45 and p[45] else None,
            circulating_market_cap=(float(p[44]) * 1e8) if len(p) > 44 and p[44] else None,
            pe=float(p[39]) if len(p) > 39 and p[39] else None,
            pb=float(p[46]) if len(p) > 46 and p[46] else None,
            ts=int(time.time() * 1000),
        )

    async def get_kline(self, code: str, days: int) -> List[KLine]:
        start = time.perf_counter()
        sym = format_stock_code(code)
        res = await with_timeout(
            self._client.get(
                KLINE_URL,
                params={"param": f"{sym},day,,,{days},qfq"},
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        data = (res.json() or {}).get("data") or {}
        block = data.get(sym) or {}
        arr = block.get("qfqday") or block.get("day") or []
        if not isinstance(arr, list) or not arr:
            raise Exception("tencent kline: no data")
        out: List[KLine] = []
        for it in arr:
            if not isinstance(it, list) or len(it) < 6:
                continue
            out.append(
                KLine(
                    code=parse_stock_code(code),
                    date=it[0],
                    open=float(it[1]),
                    close=float(it[2]),
                    high=float(it[3]),
                    low=float(it[4]),
                    volume=float(it[5]),
                    amount=0.0,
                )
            )
        return out

    async def get_minute(self, code: str) -> List[MinuteData]:
        start = time.perf_counter()
        sym = format_stock_code(code)
        res = await with_timeout(
            self._client.get(MINUTE_URL, params={"code": sym}, headers=HEADERS, timeout=TIMEOUT),
            TIMEOUT,
        )
        self._record_latency(start)
        data = (res.json() or {}).get("data") or {}
        stock_data = data.get(sym) or {}
        # 从 qt 数组提取昨收价(索引4),用于计算涨跌幅
        qt_arr = stock_data.get("qt", {}).get(sym, []) if isinstance(stock_data, dict) else []
        pre_close = 0.0
        if isinstance(qt_arr, list) and len(qt_arr) > 4 and qt_arr[4]:
            try:
                pre_close = float(qt_arr[4])
            except (ValueError, TypeError):
                pre_close = 0.0
        block = stock_data.get("data") or {}
        raw_arr = block if isinstance(block, list) else (block.get("data") or block)
        if not isinstance(raw_arr, list) or not raw_arr:
            raise Exception("tencent minute: no data")
        # 腾讯分时API返回累计成交量(已验证单调递增),需差分得到每分钟成交量
        prev_cum_vol = 0.0
        out: List[MinuteData] = []
        for s in raw_arr:
            parts = str(s).split()
            t = parts[0] if parts else ""
            time_str = (
                t[:5]
                if ":" in t
                else (f"{t[:2]}:{t[2:]}" if len(t) == 4 else t)
            )
            price = float(parts[1]) if len(parts) > 1 and parts[1] else 0.0
            # parts[2]=累计成交量,parts[3]=累计成交额(单位:元)
            cum_vol = float(parts[2]) if len(parts) > 2 and parts[2] else 0.0
            cum_amt = float(parts[3]) if len(parts) > 3 and parts[3] else 0.0
            # 差分计算每分钟成交量(确保非负,处理边界重置情况)
            minute_vol = max(0.0, cum_vol - prev_cum_vol)
            prev_cum_vol = cum_vol
            # 均价 = 累计成交额 / 累计成交量(股数),腾讯成交量单位为手(100股)
            avg = cum_amt / (cum_vol * 100) if cum_vol > 0 else price
            # 涨跌幅基于昨收价计算
            chg_pct = _round2(((price - pre_close) / pre_close) * 100) if pre_close > 0 else 0.0
            out.append(
                MinuteData(
                    code=parse_stock_code(code),
                    time=time_str,
                    price=price,
                    avg=avg,
                    volume=minute_vol,
                    change_percent=chg_pct,
                )
            )
        return out

    async def get_finance(self, code: str) -> Finance:
        raise Exception("tencent: not supported")

    async def get_money_flow(self, code: str) -> List[MoneyFlow]:
        raise Exception("tencent: not supported")

    async def get_sector_list(self) -> List[Sector]:
        raise Exception("tencent: not supported")

    async def get_sector_detail(self, id: str) -> SectorDetail:
        raise Exception("tencent: not supported")

    async def get_sector_money_flow(self) -> List[Sector]:
        raise Exception("tencent: not supported")

    async def get_market_temperature(self) -> MarketTemperature:
        raise Exception("tencent: not supported")

    async def get_index_quotes(self) -> List[IndexQuote]:
        start = time.perf_counter()
        symbols = "sh000001,sz399001,sz399006,sh000688,sz899050"
        res = await with_timeout(
            self._client.get(QUOTE_URL + symbols, headers=HEADERS, timeout=TIMEOUT),
            TIMEOUT,
        )
        self._record_latency(start)
        body = res.content.decode("gb18030", errors="ignore")
        out: List[IndexQuote] = []
        for line in body.split(";\n"):
            m = re.search(r'="([^"]*)"', line)
            if not m or not m.group(1):
                continue
            p = m.group(1).split("~")
            if len(p) < 35:
                continue
            price = float(p[3]) if p[3] else 0.0
            pre_close = float(p[4]) if p[4] else 0.0
            if not price and not pre_close:
                continue
            out.append(
                IndexQuote(
                    code=p[2] if len(p) > 2 else "",
                    name=p[1] if len(p) > 1 else "",
                    price=price,
                    change=float(p[31]) if len(p) > 31 and p[31] else _round2(price - pre_close),
                    change_percent=float(p[32]) if len(p) > 32 and p[32] else 0.0,
                    volume=float(p[6]) if len(p) > 6 and p[6] else 0.0,
                    amount=(float(p[37]) * 10000) if len(p) > 37 and p[37] else 0.0,
                    ts=int(time.time() * 1000),
                )
            )
        if not out:
            raise Exception("tencent index: no data")
        return out

    async def get_stock_list(self) -> List[Stock]:
        raise Exception("tencent: not supported")

    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]:
        raise Exception("tencent: not supported")

    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]:
        raise Exception("tencent: not supported")

    async def get_gray_market_list(self) -> List[GrayMarketData]:
        raise Exception("tencent: not supported")

    async def get_sector_stocks(self, id: str) -> List[SectorStock]:
        raise Exception("tencent: not supported")

    async def health_check(self) -> bool:
        try:
            await with_timeout(
                self._client.get(QUOTE_URL + "sh000001", headers=HEADERS, timeout=3.0),
                3.0,
            )
            self.available = True
            self._clear_error()
            return True
        except Exception as e:
            self.available = False
            self._mark_error(e)
            return False
