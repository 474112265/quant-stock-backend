"""东方财富数据源适配器 —— 全部真实接口"""
from __future__ import annotations

import asyncio
import json as _json
import time
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import httpx

from core.async_utils import map_limit, with_timeout
from core.helpers import get_board, get_exchange_prefix, parse_stock_code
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
    SectorLeader,
    SectorSimpleStock,
    SectorStock,
    Stock,
    StockQuote,
)
from core.sector_registry import sector_registry
from datasources.base import DataSource
from services.gray_market import gray_market_service

TIMEOUT = 5.0
# push2 主备域名:主域名不可达时回退到 delay 域名(返回结构一致)
_PUSH2_HOSTS = ["push2.eastmoney.com", "push2delay.eastmoney.com"]
# 仅路径部分:配合 _get() 拼接主备域名;备用域名请求参数必须与主域名完全一致
CLIST_PATH = "/api/qt/clist/get"
ULIST_PATH = "/api/qt/ulist.np/get"
CLIST_URL = "http://push2.eastmoney.com/api/qt/clist/get"
STOCK_URL = "http://push2.eastmoney.com/api/qt/stock/get"
KLINE_URL = "http://push2his.eastmoney.com/api/qt/stock/kline/get"
FFLOW_URL = "http://push2.eastmoney.com/api/qt/stock/fflow/kline/get"
ULIST_URL = "http://push2.eastmoney.com/api/qt/ulist.np/get"
PUSH2EX_ZT_URL = "https://push2ex.eastmoney.com/getTopicZTPool"
HEADERS = {"Referer": "https://quote.eastmoney.com", "User-Agent": "Mozilla/5.0"}
ZT_HEADERS = {
    "Referer": "https://quote.eastmoney.com/ztb/detail",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}


def _format_zt_time(time_val: Any) -> str:
    """将东方财富涨停池时间格式转为 HH:MM 字符串

    API 返回整数如 92500 表示 09:25,空值返回空字符串
    """
    if not time_val or time_val == "-":
        return ""
    if isinstance(time_val, str) and ":" in time_val:
        return time_val[:5]
    try:
        s = str(int(time_val)).zfill(6)
        return f"{s[:2]}:{s[2:4]}"
    except (ValueError, TypeError):
        return ""


def _round2(v: float) -> float:
    return round(v * 100) / 100


def _parse_json(res: httpx.Response) -> Any:
    """解析 JSON 响应,显式使用 UTF-8 解码以正确处理中文字符

    东方财富返回 application/json 但不带 charset,httpx 默认按 ISO-8859-1 解码,
    导致中文乱码。这里手动读取 bytes 并按 UTF-8 解码。
    """
    try:
        text = res.content.decode("utf-8", errors="ignore")
        if not text:
            return {}
        return _json.loads(text)
    except Exception:
        try:
            return res.json()
        except Exception:
            return {}


def _current_period() -> str:
    d = datetime.now()
    q = (d.month - 1) // 3 + 1
    return f"{d.year}-Q{q}"


def _time_to_minutes(s: str) -> int:
    if not s:
        return 0
    digits = "".join(c for c in s if c.isdigit())
    if len(digits) < 4:
        return 0
    h = int(digits[:2])
    m = int(digits[2:4])
    return h * 60 + m


def _analyze_limit_up_breakdown(
    minutes: List[Dict[str, Any]],
    pre_close: float,
    limit_threshold: float,
) -> Dict[str, Any]:
    if not minutes or not pre_close:
        return {"firstLimitUpTime": "", "lastLimitUpTime": "", "breakCount": 0, "resealMinutes": 0}
    limit_price = pre_close * (1 + limit_threshold)
    tolerance = max(0.001, pre_close * 0.0005)
    first = ""
    last = ""
    break_count = 0
    reseal_minutes = 0
    is_sealed = False
    break_start_time = ""
    for m in minutes:
        price = m.get("price", 0)
        at_limit = price >= limit_price - tolerance
        if at_limit:
            if not first:
                first = m.get("time", "")
            last = m.get("time", "")
            if not is_sealed and break_start_time:
                diff = _time_to_minutes(m.get("time", "")) - _time_to_minutes(break_start_time)
                if diff > reseal_minutes:
                    reseal_minutes = diff
            is_sealed = True
        elif is_sealed:
            break_count += 1
            break_start_time = m.get("time", "")
            is_sealed = False
    return {
        "firstLimitUpTime": first,
        "lastLimitUpTime": last,
        "breakCount": break_count,
        "resealMinutes": reseal_minutes,
    }


class EastMoneyDataSource(DataSource):
    """东方财富数据源"""

    name = "eastmoney"

    def __init__(self, priority: int = 1):
        super().__init__(priority)
        self._client = httpx.AsyncClient(timeout=TIMEOUT)
        self._prev_total_amount_cache: Optional[Dict[str, Any]] = None
        # 板块元数据缓存: id -> (name, change_percent, main_net)
        # 由 get_sector_list / get_sector_money_flow 成功时填充,供 get_sector_detail 兜底
        self._sector_meta: Dict[str, Tuple[str, float, float]] = {}

    def _secid(self, code: str) -> str:
        c = parse_stock_code(code)
        p = get_exchange_prefix(c)
        return f"{'1' if p == 'sh' else '0'}.{c}"

    def _date_str(self, days_ago: int = 0) -> str:
        d = datetime.now() - timedelta(days=days_ago)
        return d.strftime("%Y%m%d")

    def _diff_to_array(self, diff: Any) -> List[dict]:
        if isinstance(diff, list):
            return diff
        if isinstance(diff, dict):
            return list(diff.values())
        return []

    async def _get(self, path: str, *, params, headers, timeout=TIMEOUT):
        """统一 GET:依次尝试主备 push2 域名,第一个成功即返回;全部失败抛最后一个异常

        注意:备用域名(push2delay)请求参数必须与主域名完全一致(不含 fltt),
        f3 保持 ×100 整数除以 100 的口径。ZT 池(push2ex)域名单一,不走此方法。
        """
        last_exc: Optional[Exception] = None
        for host in _PUSH2_HOSTS:
            url = f"https://{host}{path}"
            try:
                return await self._client.get(
                    url, params=params, headers=headers, timeout=timeout
                )
            except Exception as e:  # noqa: BLE001
                last_exc = e
        raise last_exc  # type: ignore[misc]

    async def _fetch_all_sectors(self) -> List[Sector]:
        """翻页取全行业(m:90+t:2)+概念(m:90+t:3)板块,返回 Sector 列表(未排序)

        - 每类 pz=100 翻页,用 data.total 判断终止,最多 8 页防失控
          (实测: push2delay 备用域名会把 pz 硬 clamp 到 100,大页无效;
           行业 496 + 概念 ~550,按 total 翻满即可全量)
        - fields 含 f104/f105(上涨/下跌家数,整数),stock_count = f104 + f105
        """
        out: List[Sector] = []
        for fs_val, sec_type in [("m:90+t:2", "industry"), ("m:90+t:3", "concept")]:
            count = 0
            for pn in range(1, 9):
                res = await with_timeout(
                    self._get(
                        CLIST_PATH,
                        params={
                            "fid": "f3",
                            "pn": pn,
                            "pz": 100,
                            "po": 1,
                            "fs": fs_val,
                            "fields": "f12,f14,f3,f6,f62,f104,f105",
                        },
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                data = (_parse_json(res) or {}).get("data") or {}
                items = self._diff_to_array(data.get("diff"))
                if not items:
                    break
                for it in items:
                    out.append(
                        Sector(
                            id=str(it.get("f12") or ""),
                            name=str(it.get("f14", "")),
                            type=sec_type,
                            change_percent=(it.get("f3") or 0) / 100,
                            main_net=it.get("f62") or 0,
                            amount=it.get("f6") or 0,
                            stock_count=(it.get("f104") or 0) + (it.get("f105") or 0),
                        )
                    )
                count += len(items)
                total = data.get("total")
                if total is not None and count >= int(total):
                    break
        return out

    async def _resolve_sector_name(self, id: str) -> Optional[str]:
        """meta miss 时遍历行业+概念板块列表(pz=500,最多 2 页)按 f12==id 取 f14 名称

        找到即返回名称并回填 _sector_meta(change_percent/main_net 未知置 0);
        找不到返回 None。
        """
        for fs_val in ("m:90+t:2", "m:90+t:3"):
            for pn in range(1, 3):
                try:
                    res = await with_timeout(
                        self._get(
                            CLIST_PATH,
                            params={
                                "fid": "f3",
                                "pn": pn,
                                "pz": 500,
                                "po": 1,
                                "fs": fs_val,
                                "fields": "f12,f14",
                            },
                            headers=HEADERS,
                            timeout=TIMEOUT,
                        ),
                        TIMEOUT,
                    )
                except Exception:  # noqa: BLE001
                    continue
                items = self._diff_to_array(
                    ((_parse_json(res) or {}).get("data") or {}).get("diff")
                )
                if not items:
                    break
                for it in items:
                    if str(it.get("f12") or "") == id:
                        name = str(it.get("f14") or "")
                        self._sector_meta[id] = (name, 0.0, 0.0)
                        return name
                if len(items) < 500:
                    break
        return None

    async def get_quote(self, code: str) -> StockQuote:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                STOCK_URL,
                params={
                    "secid": self._secid(code),
                    "fields": "f43,f44,f45,f46,f47,f48,f57,f58,f60,f170",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        d = (_parse_json(res) or {}).get("data")
        if not d:
            raise Exception("eastmoney quote: no data")
        price = (d.get("f43") or 0) / 100
        pre_close = (d.get("f60") or 0) / 100
        return StockQuote(
            code=parse_stock_code(code),
            name=d.get("f58", ""),
            price=price,
            pre_close=pre_close,
            open=(d.get("f46") or 0) / 100,
            high=(d.get("f44") or 0) / 100,
            low=(d.get("f45") or 0) / 100,
            change=_round2(price - pre_close),
            change_percent=(d.get("f170") or 0) / 100,
            volume=d.get("f47") or 0,
            amount=d.get("f48") or 0,
            ts=int(time.time() * 1000),
        )

    async def get_kline(self, code: str, days: int) -> List[KLine]:
        start = time.perf_counter()
        beg = self._date_str(days + 90)
        end = self._date_str(0)
        res = await with_timeout(
            self._client.get(
                KLINE_URL,
                params={
                    "secid": self._secid(code),
                    "klt": 101,
                    "fqt": 1,
                    "beg": beg,
                    "end": end,
                    "fields1": "f1,f2,f3",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        data = (_parse_json(res) or {}).get("data") or {}
        kls = data.get("klines") or []
        if not kls:
            raise Exception("eastmoney kline: no data")
        result = []
        for s in kls[-days:]:
            p = s.split(",")
            if len(p) < 7:
                continue
            result.append(
                KLine(
                    code=parse_stock_code(code),
                    date=p[0],
                    open=float(p[1]),
                    close=float(p[2]),
                    high=float(p[3]),
                    low=float(p[4]),
                    volume=float(p[5]),
                    amount=float(p[6]),
                )
            )
        return result

    async def get_minute(self, code: str) -> List[MinuteData]:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                "http://push2.eastmoney.com/api/qt/stock/trends2/get",
                params={
                    "secid": self._secid(code),
                    "fields1": "f1,f2,f3",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        data = (_parse_json(res) or {}).get("data") or {}
        ts = data.get("trends") or []
        if not ts:
            raise Exception("eastmoney minute: no data")
        # 优先从 data.preClose 获取昨收价;trends2 接口经常返回 None,需回退到 get_quote
        pre_close = 0.0
        raw_pre_close = data.get("preClose")
        if raw_pre_close is not None:
            try:
                pre_close = float(raw_pre_close)
            except (ValueError, TypeError):
                pre_close = 0.0
        if pre_close <= 0:
            try:
                quote = await self.get_quote(code)
                if quote and quote.pre_close > 0:
                    pre_close = quote.pre_close
            except Exception:
                pass
        result: List[MinuteData] = []
        for s in ts:
            p = s.split(",")
            if len(p) < 6:
                continue
            price = float(p[1])
            result.append(
                MinuteData(
                    code=parse_stock_code(code),
                    time=p[0][11:] if len(p[0]) > 11 else p[0],
                    price=price,
                    avg=float(p[2]) if p[2] else 0.0,
                    volume=float(p[5]) if len(p) > 5 and p[5] else 0.0,
                    change_percent=_round2(((price - pre_close) / pre_close) * 100) if pre_close else 0.0,
                )
            )
        return result

    async def get_finance(self, code: str) -> Finance:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                STOCK_URL,
                params={
                    "secid": self._secid(code),
                    "fields": "f57,f58,f162,f167,f173,f184,f169,f186,f187,f55,f20",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        d = (_parse_json(res) or {}).get("data")
        if not d:
            raise Exception("eastmoney finance: no data")
        pe = (d.get("f162") or 0) / 100
        pb = (d.get("f167") or 0) / 100
        roe = d.get("f184") or d.get("f173") or 0
        return Finance(
            code=parse_stock_code(code),
            period=_current_period(),
            pe=pe,
            pb=pb,
            roe=roe,
            revenue_growth=(d.get("f169") or 0) / 100,
            net_margin=d.get("f187") or 0,
            gross_margin=d.get("f186") or 0,
            total_revenue=0.0,
            net_profit=0.0,
        )

    async def get_money_flow(self, code: str) -> List[MoneyFlow]:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                FFLOW_URL,
                params={
                    "secid": self._secid(code),
                    "klt": 101,
                    "lmt": 30,
                    "fields1": "f1,f2",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        data = (_parse_json(res) or {}).get("data") or {}
        kls = data.get("klines") or []
        if not kls:
            raise Exception("eastmoney moneyflow: no data")
        out: List[MoneyFlow] = []
        for s in kls:
            p = s.split(",")
            if len(p) < 6:
                continue
            out.append(
                MoneyFlow(
                    code=parse_stock_code(code),
                    date=p[0],
                    ts=int(time.time() * 1000),
                    main_net=float(p[1]),
                    small_net=float(p[2]),
                    medium_net=float(p[3]),
                    large_net=float(p[4]),
                    super_large_net=float(p[5]),
                )
            )
        return out

    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]:
        start = time.perf_counter()
        try:
            target = parse_stock_code(code)
            result = await gray_market_service.get_by_code(target)
            self._record_latency(start)
            self._clear_error()
            return result
        except Exception as e:
            self._mark_error(e)
            self._record_latency(start)
            return None

    async def get_gray_market_list(self) -> List[GrayMarketData]:
        start = time.perf_counter()
        try:
            result = await gray_market_service.get_top_list(30)
            self._record_latency(start)
            self._clear_error()
            return result
        except Exception as e:
            self._mark_error(e)
            self._record_latency(start)
            raise Exception("eastmoney grayMarketList: no data in recent 5 days")

    async def get_sector_list(self) -> List[Sector]:
        start = time.perf_counter()
        out = await self._fetch_all_sectors()
        # 回填板块元数据缓存 + 共享注册表(供 sina 兼容 BK 前缀 id)
        for s in out:
            self._sector_meta[s.id] = (s.name, s.change_percent, s.main_net)
        sector_registry.bulk_register((s.id, s.name) for s in out)
        self._record_latency(start)
        if not out:
            raise Exception("eastmoney sectorList: no data")
        # 合并行业+概念板块后,统一按涨跌幅降序排序
        out.sort(key=lambda s: s.change_percent, reverse=True)
        return out

    async def get_sector_detail(self, id: str) -> SectorDetail:
        start = time.perf_counter()
        # 板块元数据兜底:优先用缓存中的真实名称/涨跌幅/主力净流入
        meta = self._sector_meta.get(id)
        name = meta[0] if meta else None
        if name is None:
            name = await self._resolve_sector_name(id)
        change_percent = meta[1] if meta else 0.0
        main_net = meta[2] if meta else 0.0
        res = await with_timeout(
            self._get(
                CLIST_PATH,
                params={
                    "fid": "f3",
                    "pn": 1,
                    "pz": 50,
                    "po": 1,
                    "fs": f"b:{id}",
                    "fields": "f12,f14,f2,f3,f62",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        items = self._diff_to_array(((_parse_json(res) or {}).get("data") or {}).get("diff"))
        if not items:
            raise Exception("eastmoney sectorDetail: no data")
        stocks = [
            SectorSimpleStock(
                code=str(it.get("f12", "")),
                name=str(it.get("f14", "")),
                change_percent=(it.get("f3") or 0) / 100,
                price=(it.get("f2") or 0) / 100,
            )
            for it in items
        ]
        sorted_items = sorted(items, key=lambda x: x.get("f3") or 0, reverse=True)
        leaders: List[SectorLeader] = [
            SectorLeader(
                sector_id=id,
                rank=i + 1,
                code=str(it.get("f12", "")),
                name=str(it.get("f14", "")),
                change_percent=(it.get("f3") or 0) / 100,
                continuous_limit=0,
            )
            for i, it in enumerate(sorted_items[:10])
        ]
        return SectorDetail(
            id=id,
            name=name if name else str(id),
            type="industry",
            change_percent=change_percent,
            main_net=main_net,
            stock_count=len(items),
            leaders=leaders,
            stocks=stocks,
        )

    async def get_sector_money_flow(self) -> List[Sector]:
        start = time.perf_counter()
        # 同时取行业(m:90+t:2)与概念(m:90+t:3)板块,各自翻页后合并
        out = await self._fetch_all_sectors()
        # 回填板块元数据缓存 + 共享注册表
        for s in out:
            self._sector_meta[s.id] = (s.name, s.change_percent, s.main_net)
        sector_registry.bulk_register((s.id, s.name) for s in out)
        self._record_latency(start)
        if not out:
            raise Exception("eastmoney sectorFlow: no data")
        # 按主力净流入(f62)降序排序
        out.sort(key=lambda s: s.main_net, reverse=True)
        return out

    async def get_sector_stocks(self, id: str) -> List[SectorStock]:
        start = time.perf_counter()
        items: List[dict] = []
        for pn in range(1, 21):
            res = await with_timeout(
                self._get(
                    CLIST_PATH,
                    params={
                        "fid": "f3",
                        "pn": pn,
                        "pz": 100,
                        "po": 1,
                        "fs": f"b:{id}",
                        "fields": "f12,f14,f2,f3,f62",
                    },
                    headers=HEADERS,
                    timeout=TIMEOUT,
                ),
                TIMEOUT,
            )
            page = self._diff_to_array(((_parse_json(res) or {}).get("data") or {}).get("diff"))
            if not page:
                break
            items.extend(page)
            if len(page) < 100:
                break
        if not items:
            raise Exception("eastmoney sectorStocks: no data")
        try:
            gray_map = await gray_market_service.get_gray_map()
        except Exception:
            gray_map = {}
        self._record_latency(start)
        out: List[SectorStock] = []
        for it in items:
            code = str(it.get("f12", ""))
            gray = gray_map.get(code)
            out.append(
                SectorStock(
                    code=code,
                    name=str(it.get("f14", "")),
                    price=(it.get("f2") or 0) / 100,
                    change_percent=(it.get("f3") or 0) / 100,
                    main_net=it.get("f62") or 0,
                    gray_fund=float(gray.get("6") or 0) if gray else None,
                    bright_fund=float(gray.get("7") or 0) if gray else None,
                    main_with_gray=float(gray.get("8") or 0) if gray else None,
                    gray_activity=float(gray.get("11") or 0) if gray else None,
                    rank=int(gray.get("21") or 0) if gray else None,
                    in_gray_list=bool(gray),
                )
            )
        return out

    async def get_market_temperature(self) -> MarketTemperature:
        start = time.perf_counter()
        up = down = flat = limit_up = limit_down = total = 0
        sum_pct = 0.0
        total_amount = 0.0
        fs = "m:0+t:6,m:0+t:13,m:0+t:80,m:1+t:1,m:1+t:23"
        for pn in range(1, 16):
            res = await with_timeout(
                self._client.get(
                    CLIST_URL,
                    params={"fid": "f3", "pn": pn, "pz": 500, "po": 1, "fs": fs, "fields": "f3,f6,f12,f14"},
                    headers=HEADERS,
                    timeout=8.0,
                ),
                8.0,
            )
            items = self._diff_to_array(((_parse_json(res) or {}).get("data") or {}).get("diff"))
            if not items:
                break
            for it in items:
                pct = (it.get("f3") or 0) / 100
                if pct > 0.0001:
                    up += 1
                elif pct < -0.0001:
                    down += 1
                else:
                    flat += 1
                code = str(it.get("f12") or "")
                name = str(it.get("f14") or "")
                board = get_board(code)
                is_st = "ST" in name
                limit_pct = 0.05 if is_st else 0.2 if board.value in ("gem", "star") else 0.3 if board.value == "bse" else 0.1
                if pct >= limit_pct - 0.001:
                    limit_up += 1
                if pct <= -limit_pct + 0.001:
                    limit_down += 1
                sum_pct += pct
                total_amount += float(it.get("f6") or 0)
                total += 1
            if len(items) < 500:
                break
        prev_total_amount = await self._get_prev_day_total_amount()
        self._record_latency(start)
        if total == 0:
            raise Exception("eastmoney temperature: no data")
        avg = _round2(sum_pct / total)
        score = round(up / total * 100)
        label = "hot" if score >= 70 else "warm" if score >= 45 else "cool" if score >= 25 else "cold"
        amount_change = total_amount - prev_total_amount if prev_total_amount > 0 else 0
        amount_change_percent = (
            round(amount_change / prev_total_amount * 10000) / 100 if prev_total_amount > 0 else 0
        )
        return MarketTemperature(
            limit_up=limit_up,
            limit_down=limit_down,
            up_count=up,
            down_count=down,
            flat_count=flat,
            avg_change_percent=avg,
            sentiment=score,
            sentiment_label=label,
            score=score,
            ts=int(time.time() * 1000),
            total_amount=round(total_amount),
            prev_total_amount=round(prev_total_amount),
            amount_change=round(amount_change),
            amount_change_percent=amount_change_percent,
        )

    async def _get_prev_day_total_amount(self) -> float:
        if (
            self._prev_total_amount_cache
            and (time.time() * 1000 - self._prev_total_amount_cache["ts"]) < 300000
        ):
            return self._prev_total_amount_cache["value"]
        total = 0.0
        try:
            from datasources.sina import read_prev_total_amount

            total = await read_prev_total_amount()
        except Exception:
            total = 0.0
        self._prev_total_amount_cache = {"value": total, "ts": int(time.time() * 1000)}
        return total

    async def get_index_quotes(self) -> List[IndexQuote]:
        start = time.perf_counter()
        res = await with_timeout(
            self._get(
                    ULIST_PATH,
                params={
                    "fltt": 2,
                    "fields": "f12,f14,f2,f3,f4,f5,f6",
                    "secids": "1.000001,0.399001,0.399006,1.000688,0.899050",
                },
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        diff = ((_parse_json(res) or {}).get("data") or {}).get("diff")
        if not diff:
            raise Exception("eastmoney index: no data")
        out: List[IndexQuote] = []
        items = diff.values() if isinstance(diff, dict) else diff
        for it in items:
            out.append(
                IndexQuote(
                    code=str(it.get("f12", "")),
                    name=str(it.get("f14", "")),
                    price=it.get("f2") or 0,
                    change=it.get("f4") or 0,
                    change_percent=it.get("f3") or 0,
                    volume=it.get("f5") or 0,
                    amount=it.get("f6") or 0,
                    ts=int(time.time() * 1000),
                )
            )
        return out

    async def get_stock_list(self) -> List[Stock]:
        """全 A 股列表(东财 push2 clist)

        注意: push2 该接口对部分 fields (如 f20/f9/f23/f47/f48) 会间歇性 502。
        因此这里只使用 limit_up_pool 验证可用的最小字段集,并加重试。
        HybridDataSource 已将 sina 设为 stock_list 首选,本方法作为兜底。
        """
        start = time.perf_counter()
        fs = "m:0+t:6,m:0+t:13,m:0+t:80,m:1+t:1,m:1+t:2,m:1+t:23"
        fields = "f12,f14,f2,f3,f5,f6,f8,f15,f16,f17,f18,f100"
        all_items: List[dict] = []
        for pn in range(1, 6):
            # 重试 3 次,应对 push2 间歇性 502
            res: Optional[httpx.Response] = None
            for _ in range(3):
                try:
                    res = await with_timeout(
                        self._client.get(
                            CLIST_URL,
                            params={"fid": "f3", "pn": pn, "pz": 100, "po": 1, "fs": fs, "fields": fields},
                            headers=HEADERS,
                            timeout=8.0,
                        ),
                        8.0,
                    )
                    if res.status_code == 200 and res.text:
                        break
                except Exception:
                    res = None
                await asyncio.sleep(0.3)
            if res is None or not res.text:
                break
            items = self._diff_to_array(((_parse_json(res) or {}).get("data") or {}).get("diff"))
            if not items:
                break
            all_items.extend(items)
            if len(items) < 100:
                break
        self._record_latency(start)
        if not all_items:
            raise Exception("eastmoney stockList: no data")
        from core.types import StockSnapshot

        out: List[Stock] = []
        for it in all_items:
            code = str(it.get("f12", ""))
            name = str(it.get("f14", ""))
            out.append(
                Stock(
                    code=code,
                    name=name,
                    sector=str(it.get("f100") or "其他"),
                    sector_id="IND-00",
                    board=get_board(code),
                    market_cap=0,
                    is_st="ST" in name,
                    list_date="2020-01-01",
                    snapshot=StockSnapshot(
                        price=(it.get("f2") or 0) / 100,
                        change_percent=(it.get("f3") or 0) / 100,
                        pe=0.0,
                        pb=0.0,
                        roe=0.0,
                        volume=it.get("f5") or 0,
                        amount=it.get("f6") or 0,
                    ),
                )
            )
        return out

    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]:
        """使用东方财富涨停池 API(push2ex) 获取当日涨停股数据

        直接返回连板数、封板资金、炸板次数等,无需 K 线计算
        API: https://push2ex.eastmoney.com/getTopicZTPool
        """
        start = time.perf_counter()
        actual_date = date or datetime.now().strftime("%Y%m%d")
        all_pool: List[dict] = []
        for page_index in range(0, 3):
            res = await with_timeout(
                self._client.get(
                    PUSH2EX_ZT_URL,
                    params={
                        "ut": "7eea3edcaed734bea9cbfc24409ed989",
                        "dpt": "wz.ztzt",
                        "Pageindex": page_index,
                        "pagesize": 200,
                        "sort": "fbt:asc",
                        "date": actual_date,
                    },
                    headers=ZT_HEADERS,
                    timeout=8.0,
                ),
                8.0,
            )
            d = _parse_json(res) or {}
            pool = (d.get("data") or {}).get("pool") or []
            if not pool:
                break
            all_pool.extend(pool)
            if len(pool) < 200:
                break
        if not all_pool:
            self._record_latency(start)
            raise Exception("eastmoney limitUpPool: push2ex returned no data")

        stocks: List[LimitUpStock] = []
        for item in all_pool:
            code = str(item.get("c", ""))
            if not code:
                continue
            name = str(item.get("n", ""))
            price = float(item.get("p", 0) or 0) / 1000
            change_pct = float(item.get("zdp", 0) or 0)
            amount = float(item.get("amount", 0) or 0)
            turnover = float(item.get("hs", 0) or 0)
            seal_amount = float(item.get("fund", 0) or 0)
            volume = 0
            lbc = int(item.get("lbc", 1) or 1)
            zbc = int(item.get("zbc", 0) or 0)
            fbt_raw = item.get("fbt")
            lbt_raw = item.get("lbt")
            fbt = _format_zt_time(fbt_raw)
            lbt = _format_zt_time(lbt_raw)
            industry = str(item.get("hybk", "其他") or "其他")

            # 一字板判断: 首次封板时间在 09:25(集合竞价) = 一字板
            is_one_word = fbt_raw is not None and int(fbt_raw or 0) <= 92500

            seal_ratio = min(seal_amount / amount, 1) if amount > 0 else 0
            first_limit_up_time = fbt or ("09:25" if is_one_word else "09:30")
            last_limit_up_time = lbt or ("15:00" if seal_amount > 0 else "")

            stocks.append(
                LimitUpStock(
                    code=parse_stock_code(code),
                    name=name,
                    price=price,
                    change_percent=change_pct,
                    limit_up_count=lbc,
                    is_one_word=is_one_word,
                    first_limit_up_time=first_limit_up_time,
                    last_limit_up_time=last_limit_up_time,
                    seal_amount=seal_amount,
                    seal_ratio=seal_ratio,
                    break_count=zbc,
                    reseal_minutes=0,
                    open_count=zbc,
                    volume=volume,
                    amount=amount,
                    turnover=turnover,
                    industry=industry,
                    ts=int(time.time() * 1000),
                )
            )

        self._record_latency(start)
        stocks.sort(
            key=lambda x: (-x.limit_up_count, x.break_count, -x.seal_amount)
        )
        return stocks

    async def health_check(self) -> bool:
        try:
            await with_timeout(
                self._get(
                    "/api/qt/stock/get",
                    params={"secid": "1.000001", "fields": "f43"},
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
