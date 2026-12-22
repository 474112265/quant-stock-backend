"""新浪财经数据源适配器"""
from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import httpx

from core.async_utils import map_limit, with_timeout
from core.helpers import (
    format_stock_code,
    get_board,
    parse_stock_code,
    price_limit,
)
from core.types import (
    GrayMarketData,
    IndexQuote,
    KLine,
    LimitUpStock,
    MarketTemperature,
    MinuteData,
    MoneyFlow,
    Finance,
    Sector,
    SectorDetail,
    SectorLeader,
    SectorSimpleStock,
    SectorStock,
    Stock,
    StockQuote,
)
from datasources.base import DataSource
from core.sector_registry import sector_registry
from services.gray_market import gray_market_service

TIMEOUT = 5.0
QUOTE_URL = "http://hq.sinajs.cn/list="
KLINE_URL = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
RANK_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
NODES_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodes"
TENCENT_QUOTE_URL = "http://qt.gtimg.cn/q="
HEADERS = {"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"}

CACHE_DIR = Path(__file__).resolve().parent.parent / ".cache"
try:
    CACHE_DIR.mkdir(exist_ok=True)
except Exception:
    pass
PREV_AMOUNT_FILE = CACHE_DIR / "prev_total_amount.json"
MAX_CACHE_ENTRIES = 10


def _today_str() -> str:
    d = datetime.now()
    return f"{d.year}-{d.month:02d}-{d.day:02d}"


async def _read_cache_array() -> List[Dict[str, Any]]:
    try:
        raw = PREV_AMOUNT_FILE.read_text(encoding="utf-8")
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return parsed
        if isinstance(parsed, dict) and "amount" in parsed and "date" in parsed:
            return [parsed]
    except Exception:
        pass
    return []


async def read_prev_total_amount() -> float:
    arr = await _read_cache_array()
    if not arr:
        return 0.0
    today = _today_str()
    latest = arr[0]
    if latest.get("date") == today:
        if len(arr) < 2:
            return 0.0
        prev = next((it for it in arr[1:] if it.get("date", "") < today), None)
        return float(prev["amount"]) if prev else 0.0
    return float(latest.get("amount") or 0)


async def _write_today_total_amount(amount: float) -> None:
    now = datetime.now()
    if now.hour < 15 or (now.hour == 15 and now.minute < 5):
        return
    if now.weekday() >= 5:
        return
    try:
        arr = await _read_cache_array()
        today = _today_str()
        filtered = [it for it in arr if it.get("date") != today]
        filtered.insert(0, {"date": today, "amount": amount})
        trimmed = filtered[:MAX_CACHE_ENTRIES]
        PREV_AMOUNT_FILE.write_text(json.dumps(trimmed, ensure_ascii=False), encoding="utf-8")
    except Exception:
        pass


# 45 个新浪行业板块节点
SINA_INDUSTRY_NODES: List[Dict[str, str]] = [
    {"id": "new_blhy", "name": "玻璃行业"}, {"id": "new_cmyl", "name": "传媒娱乐"},
    {"id": "new_cbzz", "name": "船舶制造"}, {"id": "new_dlhy", "name": "电力行业"},
    {"id": "new_dqhy", "name": "电器行业"}, {"id": "new_dzqj", "name": "电子器件"},
    {"id": "new_dzxx", "name": "电子信息"}, {"id": "new_fdsb", "name": "发电设备"},
    {"id": "new_fzjx", "name": "纺织机械"}, {"id": "new_fzhy", "name": "纺织行业"},
    {"id": "new_fjzz", "name": "飞机制造"}, {"id": "new_fzxl", "name": "服装鞋类"},
    {"id": "new_gthy", "name": "钢铁行业"}, {"id": "new_glql", "name": "公路桥梁"},
    {"id": "new_gsgq", "name": "供水供气"}, {"id": "new_hghy", "name": "化工行业"},
    {"id": "new_hqhy", "name": "化纤行业"}, {"id": "new_hbhy", "name": "环保行业"},
    {"id": "new_jxhy", "name": "机械行业"}, {"id": "new_jdhy", "name": "家电行业"},
    {"id": "new_jjhy", "name": "家具行业"}, {"id": "new_jzjc", "name": "建筑建材"},
    {"id": "new_jtys", "name": "交通运输"}, {"id": "new_jdly", "name": "酒店旅游"},
    {"id": "new_kfq", "name": "开发区"}, {"id": "new_mthy", "name": "煤炭行业"},
    {"id": "new_mtc", "name": "摩托车"}, {"id": "new_ljhy", "name": "酿酒行业"},
    {"id": "new_nlmy", "name": "农林牧渔"}, {"id": "new_nyhf", "name": "农药化肥"},
    {"id": "new_qczz", "name": "汽车制造"}, {"id": "new_sybh", "name": "商业百货"},
    {"id": "new_sphy", "name": "食品行业"}, {"id": "new_snhy", "name": "水泥行业"},
    {"id": "new_slzp", "name": "塑料制品"}, {"id": "new_tchy", "name": "陶瓷行业"},
    {"id": "new_wzwm", "name": "物资外贸"}, {"id": "new_ylqx", "name": "医疗器械"},
    {"id": "new_yqyb", "name": "仪器仪表"}, {"id": "new_ysbz", "name": "印刷包装"},
    {"id": "new_zzhy", "name": "造纸行业"}, {"id": "new_syhy", "name": "石油行业"},
    {"id": "new_zhhy", "name": "综合行业"}, {"id": "new_jrhy", "name": "金融行业"},
    {"id": "new_fdc", "name": "房地产"}, {"id": "new_qthy", "name": "其它行业"},
]


def _round2(v: float) -> float:
    return round(v * 100) / 100


def _analyze_sina_limit_up(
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

    def time_to_minutes(t: str) -> int:
        parts = t.split(":")
        if len(parts) < 2:
            return 0
        try:
            return int(parts[0]) * 60 + int(parts[1])
        except Exception:
            return 0

    for m in minutes:
        price = m.get("price", 0)
        at_limit = price >= limit_price - tolerance
        if at_limit:
            if not first:
                first = m.get("time", "")
            last = m.get("time", "")
            if not is_sealed and break_start_time:
                diff = time_to_minutes(m.get("time", "")) - time_to_minutes(break_start_time)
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


class SinaDataSource(DataSource):
    """新浪财经数据源"""

    name = "sina"

    def __init__(self, priority: int = 2):
        super().__init__(priority)
        self._client = httpx.AsyncClient(timeout=TIMEOUT)
        self._industry_cache: Optional[Dict[str, Any]] = None
        self._concept_cache: Optional[Dict[str, Any]] = None
        self._concept_nodes_cache: Optional[Dict[str, Any]] = None
        self._prev_total_amount_cache: Optional[Dict[str, Any]] = None

    async def _fetch_all_industry_stocks(self) -> Dict[str, list]:
        if self._industry_cache and (time.time() * 1000 - self._industry_cache["ts"]) < 15000:
            return self._industry_cache["stocks"]
        result: Dict[str, list] = {}

        async def _fetch(node: dict) -> None:
            try:
                res = await with_timeout(
                    self._client.get(
                        RANK_URL,
                        params={
                            "page": 1,
                            "num": 100,
                            "sort": "changepercent",
                            "asc": 0,
                            "node": node["id"],
                            "symbol": "",
                            "_s_r_a": "init",
                        },
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                items = res.json() or []
                if isinstance(items, list) and items:
                    result[node["id"]] = items
            except Exception:
                pass

        await map_limit(SINA_INDUSTRY_NODES, 10, _fetch)
        self._industry_cache = {"stocks": result, "ts": int(time.time() * 1000)}
        return result

    async def _fetch_concept_nodes(self) -> List[Dict[str, str]]:
        if self._concept_nodes_cache and (time.time() * 1000 - self._concept_nodes_cache["ts"]) < 86400000:
            return self._concept_nodes_cache["nodes"]
        try:
            res = await with_timeout(
                self._client.get(NODES_URL, headers=HEADERS, timeout=TIMEOUT),
                TIMEOUT,
            )
            data = res.json()
            a_stock_cats = (((data or [])[1] or [])[0] or [])[1]
            if not isinstance(a_stock_cats, list):
                raise Exception("invalid getHQNodes structure")
            concept_cat = next(
                (c for c in a_stock_cats if isinstance(c, list) and c and c[0] == "概念板块"),
                None,
            )
            if not concept_cat or not isinstance(concept_cat[1], list):
                raise Exception("concept category not found")
            seen = set()
            nodes: List[Dict[str, str]] = []
            for n in concept_cat[1]:
                if isinstance(n, list) and len(n) >= 3 and n[2] and n[2] not in seen:
                    seen.add(n[2])
                    nodes.append({"id": str(n[2]), "name": str(n[0])})
            self._concept_nodes_cache = {"nodes": nodes, "ts": int(time.time() * 1000)}
            return nodes
        except Exception:
            return []

    async def _fetch_all_concept_stocks(self) -> Dict[str, list]:
        if self._concept_cache and (time.time() * 1000 - self._concept_cache["ts"]) < 60000:
            return self._concept_cache["stocks"]
        nodes = await self._fetch_concept_nodes()
        if not nodes:
            return {}
        result: Dict[str, list] = {}

        async def _fetch(node: dict) -> None:
            try:
                res = await with_timeout(
                    self._client.get(
                        RANK_URL,
                        params={
                            "page": 1,
                            "num": 100,
                            "sort": "changepercent",
                            "asc": 0,
                            "node": node["id"],
                            "symbol": "",
                            "_s_r_a": "init",
                        },
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                items = res.json() or []
                if isinstance(items, list) and items:
                    result[node["id"]] = items
            except Exception:
                pass

        await map_limit(nodes, 20, _fetch)
        self._concept_cache = {"stocks": result, "ts": int(time.time() * 1000)}
        return result

    async def get_quote(self, code: str) -> StockQuote:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                QUOTE_URL + format_stock_code(code),
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        body = res.content.decode("gb18030", errors="ignore")
        m = re.search(r'="([^"]*)"', body)
        if not m or not m.group(1):
            raise Exception("sina quote: no data")
        p = m.group(1).split(",")
        price = float(p[3]) if p[3] else float(p[1]) if p[1] else 0.0
        pre_close = float(p[2]) if p[2] else 0.0
        return StockQuote(
            code=parse_stock_code(code),
            name=p[0],
            price=price,
            pre_close=pre_close,
            open=float(p[1]) if p[1] else 0.0,
            high=float(p[4]) if len(p) > 4 and p[4] else 0.0,
            low=float(p[5]) if len(p) > 5 and p[5] else 0.0,
            change=_round2(price - pre_close),
            change_percent=_round2(((price - pre_close) / pre_close) * 100) if pre_close else 0.0,
            volume=(float(p[8]) / 100) if len(p) > 8 and p[8] else 0.0,
            amount=float(p[9]) if len(p) > 9 and p[9] else 0.0,
            ts=int(time.time() * 1000),
        )

    async def get_kline(self, code: str, days: int) -> List[KLine]:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                KLINE_URL,
                params={"symbol": format_stock_code(code), "scale": 240, "datalen": days},
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        arr = res.json() or []
        if not isinstance(arr, list) or not arr:
            raise Exception("sina kline: no data")
        out: List[KLine] = []
        for it in arr:
            out.append(
                KLine(
                    code=parse_stock_code(code),
                    date=it.get("day", ""),
                    open=float(it.get("open", 0)),
                    close=float(it.get("close", 0)),
                    high=float(it.get("high", 0)),
                    low=float(it.get("low", 0)),
                    volume=float(it.get("volume", 0)),
                    amount=0.0,
                )
            )
        return out

    async def get_minute(self, code: str) -> List[MinuteData]:
        start = time.perf_counter()
        res = await with_timeout(
            self._client.get(
                KLINE_URL,
                params={"symbol": format_stock_code(code), "scale": 1, "datalen": 242},
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        self._record_latency(start)
        arr = res.json() or []
        if not isinstance(arr, list) or not arr:
            raise Exception("sina minute: no data")
        # 新浪分时K线不返回昨收价,需调用 get_quote 获取
        pre_close = 0.0
        try:
            quote = await self.get_quote(code)
            if quote and quote.pre_close > 0:
                pre_close = quote.pre_close
        except Exception:
            pass
        # 若仍无昨收价,使用首条数据开盘价作为兜底
        if pre_close <= 0 and arr:
            try:
                pre_close = float(arr[0].get("open", 0)) or 0.0
            except (ValueError, TypeError):
                pre_close = 0.0
        out: List[MinuteData] = []
        cum_vol = 0.0
        cum_pv = 0.0  # 累计 price*volume,用于近似 VWAP 均价(新浪无成交额字段)
        for it in arr:
            t = str(it.get("day", ""))
            time_str = t[11:16] if len(t) >= 16 else t
            close = float(it.get("close", 0))
            vol = float(it.get("volume", 0))
            cum_vol += vol
            cum_pv += close * vol
            avg = cum_pv / cum_vol if cum_vol > 0 else close
            chg_pct = _round2(((close - pre_close) / pre_close) * 100) if pre_close > 0 else 0.0
            out.append(
                MinuteData(
                    code=parse_stock_code(code),
                    time=time_str,
                    price=close,
                    avg=avg,
                    volume=vol,
                    change_percent=chg_pct,
                )
            )
        return out

    async def get_finance(self, code: str) -> Finance:
        raise Exception("sina: not supported")

    async def get_money_flow(self, code: str) -> List[MoneyFlow]:
        raise Exception("sina: not supported")

    async def get_sector_list(self) -> List[Sector]:
        start = time.perf_counter()
        industry_data = await self._fetch_all_industry_stocks()
        concept_data = await self._fetch_all_concept_stocks()
        sectors: List[Sector] = []
        for node in SINA_INDUSTRY_NODES:
            stocks = industry_data.get(node["id"])
            if not stocks:
                continue
            avg_pct = sum(float(s.get("changepercent") or 0) for s in stocks) / len(stocks)
            total_amount = sum(float(s.get("amount") or 0) for s in stocks)
            # 新浪无板块真实主力净流入数据,0 表示不可用,绝不伪装
            sectors.append(
                Sector(
                    id=node["id"],
                    name=node["name"],
                    type="industry",
                    change_percent=round(avg_pct * 100) / 100,
                    main_net=0.0,
                    amount=round(total_amount),
                    stock_count=len(stocks),
                )
            )
        concept_nodes = self._concept_nodes_cache["nodes"] if self._concept_nodes_cache else []
        for node in concept_nodes:
            stocks = concept_data.get(node["id"])
            if not stocks:
                continue
            avg_pct = sum(float(s.get("changepercent") or 0) for s in stocks) / len(stocks)
            total_amount = sum(float(s.get("amount") or 0) for s in stocks)
            sectors.append(
                Sector(
                    id=node["id"],
                    name=node["name"],
                    type="concept",
                    change_percent=round(avg_pct * 100) / 100,
                    main_net=0.0,
                    amount=round(total_amount),
                    stock_count=len(stocks),
                )
            )
        self._record_latency(start)
        if not sectors:
            raise Exception("sina sectorList: no data")
        return sectors

    async def get_sector_detail(self, id: str) -> SectorDetail:
        start = time.perf_counter()
        # 兼容东财 BK 前缀板块 id:通过共享注册表查真实名称,再按名称匹配新浪节点
        if id.startswith("BK"):
            bk_name = sector_registry.lookup(id)
            if not bk_name:
                raise Exception(f"sina sectorDetail: unknown node id {id}")
            node = next((n for n in SINA_INDUSTRY_NODES if n["name"] == bk_name), None)
            concept_node = None
            if self._concept_nodes_cache:
                concept_node = next(
                    (n for n in self._concept_nodes_cache["nodes"] if n["name"] == bk_name),
                    None,
                )
            if node:
                id = node["id"]
            elif concept_node:
                id = concept_node["id"]
            else:
                raise Exception(
                    f"sina sectorDetail: unknown node id {id} (name={bk_name})"
                )
        node = next((n for n in SINA_INDUSTRY_NODES if n["id"] == id), None)
        concept_node = None
        if self._concept_nodes_cache:
            concept_node = next(
                (n for n in self._concept_nodes_cache["nodes"] if n["id"] == id),
                None,
            )
        if not node and not concept_node:
            raise Exception(f"sina sectorDetail: unknown node id {id}")
        is_concept = (not node) and (concept_node is not None)
        node_name = (node or concept_node)["name"]
        node_type = "concept" if is_concept else "industry"
        data = await self._fetch_all_concept_stocks() if is_concept else await self._fetch_all_industry_stocks()
        stocks = data.get(id)
        if not stocks:
            raise Exception(f"sina sectorDetail: no data for node {id}")
        sum_pct = 0.0
        total_amount = 0.0
        for s in stocks:
            sum_pct += float(s.get("changepercent") or 0)
            total_amount += float(s.get("amount") or 0)
        avg_pct = sum_pct / len(stocks) if stocks else 0.0
        stock_list: List[SectorSimpleStock] = [
            SectorSimpleStock(
                code=parse_stock_code(str(s.get("code") or "")),
                name=str(s.get("name") or ""),
                change_percent=float(s.get("changepercent") or 0),
                price=float(s.get("trade") or 0),
            )
            for s in stocks
        ]
        sorted_stocks = sorted(stocks, key=lambda x: float(x.get("changepercent") or 0), reverse=True)
        leaders: List[SectorLeader] = [
            SectorLeader(
                sector_id=id,
                rank=i + 1,
                code=parse_stock_code(str(it.get("code") or "")),
                name=str(it.get("name") or ""),
                change_percent=float(it.get("changepercent") or 0),
                continuous_limit=0,
            )
            for i, it in enumerate(sorted_stocks[:10])
        ]
        self._record_latency(start)
        return SectorDetail(
            id=id,
            name=node_name,
            type=node_type,
            change_percent=round(avg_pct * 100) / 100,
            # 新浪无板块真实主力净流入数据,0 表示不可用,绝不伪装
            main_net=0.0,
            amount=round(total_amount),
            stock_count=len(stocks),
            leaders=leaders,
            stocks=stock_list,
        )

    async def get_sector_money_flow(self) -> List[Sector]:
        # 新浪无板块真实主力净流入数据,诚实失败优于返回伪装数据
        raise Exception("sina: sector money flow not supported")

    async def get_market_temperature(self) -> MarketTemperature:
        start = time.perf_counter()
        up = down = flat = limit_up = limit_down = total = 0
        sum_pct = 0.0
        total_amount = 0.0
        all_items: List[dict] = []
        MAX_PAGES = 60
        for pn in range(1, MAX_PAGES + 1):
            try:
                res = await with_timeout(
                    self._client.get(
                        RANK_URL,
                        params={
                            "page": pn,
                            "num": 100,
                            "sort": "changepercent",
                            "asc": 0,
                            "node": "hs_a",
                            "symbol": "",
                            "_s_r_a": "init",
                        },
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                items = res.json() or []
            except Exception:
                break
            if not isinstance(items, list) or not items:
                break
            all_items.extend(items)
            if len(items) < 100:
                break
        for s in all_items:
            pct = float(s.get("changepercent") or 0)
            if pct > 0.01:
                up += 1
            elif pct < -0.01:
                down += 1
            else:
                flat += 1
            code = str(s.get("code") or "")
            name = str(s.get("name") or "")
            board = get_board(code)
            is_st = "ST" in name
            limit_pct = 5 if is_st else 20 if board.value in ("gem", "star") else 30 if board.value == "bse" else 10
            if pct >= limit_pct - 0.1:
                limit_up += 1
            if pct <= -limit_pct + 0.1:
                limit_down += 1
            sum_pct += pct
            total += 1
            total_amount += float(s.get("amount") or 0)
        if total_amount > 0:
            asyncio.ensure_future(_write_today_total_amount(total_amount))
        self._record_latency(start)
        if total == 0:
            raise Exception("sina temperature: no data")
        avg = round(sum_pct / total * 100) / 100
        score = round(up / total * 100)
        label = "hot" if score >= 70 else "warm" if score >= 45 else "cool" if score >= 25 else "cold"
        prev_total_amount = await self._get_prev_day_total_amount()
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

    async def _get_total_amount_from_index(self) -> float:
        try:
            res = await with_timeout(
                self._client.get(
                    QUOTE_URL + "sh000001,sz399001,bj899050",
                    headers=HEADERS,
                    timeout=TIMEOUT,
                ),
                TIMEOUT,
            )
            body = res.content.decode("gb18030", errors="ignore")
            total = 0.0
            for line in body.split(";"):
                if "hq_str_" not in line:
                    continue
                m = re.search(r'="([^"]*)"', line)
                if not m or not m.group(1):
                    continue
                p = m.group(1).split(",")
                if len(p) < 10:
                    continue
                total += float(p[9] or 0)
            return total
        except Exception:
            return 0.0

    async def _get_prev_day_total_amount(self) -> float:
        if (
            self._prev_total_amount_cache
            and (time.time() * 1000 - self._prev_total_amount_cache["ts"]) < 300000
        ):
            return self._prev_total_amount_cache["value"]
        value = await read_prev_total_amount()
        self._prev_total_amount_cache = {"value": value, "ts": int(time.time() * 1000)}
        return value

    async def get_index_quotes(self) -> List[IndexQuote]:
        raise Exception("sina: not supported")

    async def get_stock_list(self) -> List[Stock]:
        """获取全 A 股列表(使用新浪 Market_Center.getHQNodeData, node=hs_a)

        替代失效的 eastmoney push2 /api/qt/clist/get 接口。
        字段映射:
          code, name -> Stock.code/name
          trade -> snapshot.price
          changepercent -> snapshot.change_percent
          volume, amount -> snapshot.volume/amount
        board 由 get_board(code) 推断; sector 暂用 "其他" (新浪此接口不返回行业)。
        """
        start = time.perf_counter()
        all_items: List[dict] = []
        # 分页拉取, 每页 100, 共约 55 页(5500+ 股); 早停以省时
        MAX_PAGES = 60
        for pn in range(1, MAX_PAGES + 1):
            try:
                res = await with_timeout(
                    self._client.get(
                        RANK_URL,
                        params={
                            "page": pn,
                            "num": 100,
                            "sort": "changepercent",
                            "asc": 0,
                            "node": "hs_a",
                            "symbol": "",
                            "_s_r_a": "init",
                        },
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                items = res.json() or []
            except Exception:
                break
            if not isinstance(items, list) or not items:
                break
            all_items.extend(items)
            if len(items) < 100:
                break
        self._record_latency(start)
        if not all_items:
            raise Exception("sina stockList: no data")
        from core.types import StockSnapshot

        out: List[Stock] = []
        for it in all_items:
            code = str(it.get("code") or "")
            name = str(it.get("name") or "")
            if not code or not name:
                continue
            trade = float(it.get("trade") or 0)
            change_percent = float(it.get("changepercent") or 0)
            volume = float(it.get("volume") or 0)
            amount = float(it.get("amount") or 0)
            out.append(
                Stock(
                    code=parse_stock_code(code),
                    name=name,
                    sector=str(it.get("industry") or "其他"),
                    sector_id="IND-00",
                    board=get_board(code),
                    market_cap=0.0,
                    is_st="ST" in name or "*ST" in name,
                    list_date="2020-01-01",
                    snapshot=StockSnapshot(
                        price=trade,
                        change_percent=change_percent,
                        pe=0.0,
                        pb=0.0,
                        roe=0.0,
                        volume=volume,
                        amount=amount,
                    ),
                )
            )
        return out

    async def get_limit_up_pool(self, date: Optional[str] = None) -> List[LimitUpStock]:
        start = time.perf_counter()
        all_items: List[dict] = []
        for pn in range(1, 7):
            res = await with_timeout(
                self._client.get(
                    RANK_URL,
                    params={
                        "page": pn,
                        "num": 80,
                        "sort": "changepercent",
                        "asc": 0,
                        "node": "hs_a",
                        "symbol": "",
                        "_s_r_a": "init",
                    },
                    headers=HEADERS,
                    timeout=TIMEOUT,
                ),
                TIMEOUT,
            )
            items = res.json() or []
            if not isinstance(items, list) or not items:
                break
            all_items.extend(items)
            if len(items) < 80:
                break
        if not all_items:
            raise Exception("sina limitUpPool: no list data")
        limit_ups = []
        for it in all_items:
            code = str(it.get("code") or "")
            name = str(it.get("name") or "")
            pct = float(it.get("changepercent") or 0)
            board = get_board(code)
            is_st = "ST" in name
            limit = 4.9 if is_st else 19.9 if board.value in ("gem", "star") else 29.9 if board.value == "bse" else 9.9
            if pct >= limit and not name.startswith("N") and "退" not in name:
                limit_ups.append(it)
        if not limit_ups:
            self._record_latency(start)
            raise Exception("sina limitUpPool: no limit-up stocks")

        seal_map = await self._get_batch_seal_amounts([str(it.get("code") or "") for it in limit_ups])

        async def _process(it: dict) -> Optional[LimitUpStock]:
            code = str(it.get("code") or "")
            name = str(it.get("name") or "")
            close = float(it.get("trade") or 0)
            pre_close = float(it.get("settlement") or 0)
            change_percent = float(it.get("changepercent") or 0)
            open_p = float(it.get("open") or 0)
            high = float(it.get("high") or 0)
            low = float(it.get("low") or 0)
            volume = float(it.get("volume") or 0)
            amount = float(it.get("amount") or 0)
            turnover = float(it.get("turnoverratio") or 0)
            industry = ""
            board = get_board(code)
            is_st = "ST" in name
            limit_pct = 5 if is_st else 20 if board.value in ("gem", "star") else 30 if board.value == "bse" else 10
            limit_threshold = limit_pct / 100
            is_one_word = (
                pre_close > 0
                and open_p == high
                and high == low
                and low == close
                and open_p >= pre_close * (1 + limit_threshold * 0.5)
            )
            limit_up_count = 1
            try:
                kl = await self.get_kline(code, 12)
                count = 0
                for i in range(len(kl) - 1, -1, -1):
                    prev = kl[i - 1].close if i > 0 else kl[i].open
                    if not prev:
                        break
                    pct = (kl[i].close - prev) / prev * 100
                    if pct >= limit_pct - 0.6:
                        count += 1
                    else:
                        break
                limit_up_count = max(1, count)
            except Exception:
                pass
            seal_amount = seal_map.get(code, 0.0)
            seal_ratio = min(seal_amount / amount, 1) if amount > 0 else 0
            first_limit_up_time = ""
            last_limit_up_time = ""
            break_count = 0
            reseal_minutes = 0
            if is_one_word:
                first_limit_up_time = "09:25"
                last_limit_up_time = "15:00"
                break_count = 0
            else:
                try:
                    minutes = await self._get_minute5(code)
                    analysis = _analyze_sina_limit_up(minutes, pre_close, limit_threshold)
                    first_limit_up_time = analysis["firstLimitUpTime"]
                    last_limit_up_time = analysis["lastLimitUpTime"]
                    break_count = analysis["breakCount"]
                    reseal_minutes = analysis["resealMinutes"]
                except Exception:
                    pass
            return LimitUpStock(
                code=parse_stock_code(code),
                name=name,
                price=close,
                change_percent=change_percent,
                limit_up_count=limit_up_count,
                is_one_word=is_one_word,
                first_limit_up_time=first_limit_up_time,
                last_limit_up_time=last_limit_up_time,
                seal_amount=seal_amount,
                seal_ratio=seal_ratio,
                break_count=break_count,
                reseal_minutes=reseal_minutes,
                open_count=break_count,
                volume=volume,
                amount=amount,
                turnover=turnover,
                industry=industry,
                ts=int(time.time() * 1000),
            )

        detailed_raw = await map_limit(limit_ups, 10, _process)
        detailed: List[LimitUpStock] = [d for d in detailed_raw if d is not None]
        self._record_latency(start)
        detailed.sort(key=lambda x: (-x.limit_up_count, x.break_count, -x.seal_amount))
        return detailed

    async def _get_batch_seal_amounts(self, codes: List[str]) -> Dict[str, float]:
        result: Dict[str, float] = {}
        if not codes:
            return result
        BATCH = 30
        for i in range(0, len(codes), BATCH):
            batch = codes[i:i + BATCH]
            query = ",".join(format_stock_code(c) for c in batch)
            try:
                res = await with_timeout(
                    self._client.get(
                        TENCENT_QUOTE_URL + query,
                        headers=HEADERS,
                        timeout=TIMEOUT,
                    ),
                    TIMEOUT,
                )
                text = res.content.decode("gb18030", errors="ignore")
                for line in text.split(";"):
                    if "v_" not in line:
                        continue
                    m = re.search(r'v_(\w+)="([^"]*)"', line)
                    if not m:
                        continue
                    full_code = m.group(1)
                    code = parse_stock_code(full_code)
                    parts = m.group(2).split("~")
                    if len(parts) < 13:
                        continue
                    bid1_price = float(parts[9] or 0)
                    bid1_vol = float(parts[10] or 0)
                    seal_amount = round(bid1_vol * 100 * bid1_price)
                    result[code] = seal_amount
            except Exception:
                pass
        return result

    async def _get_minute5(self, code: str) -> List[Dict[str, Any]]:
        res = await with_timeout(
            self._client.get(
                KLINE_URL,
                params={"symbol": format_stock_code(code), "scale": 5, "datalen": 48},
                headers=HEADERS,
                timeout=TIMEOUT,
            ),
            TIMEOUT,
        )
        arr = res.json() or []
        if not isinstance(arr, list) or not arr:
            raise Exception("sina minute5: no data")
        out: List[Dict[str, Any]] = []
        for it in arr:
            t = str(it.get("day", ""))
            time_str = t[11:16] if len(t) >= 16 else t
            out.append({"time": time_str, "price": float(it.get("close") or 0)})
        return out

    async def get_gray_market(self, code: str) -> Optional[GrayMarketData]:
        raise Exception("sina: not supported")

    async def get_gray_market_list(self) -> List[GrayMarketData]:
        raise Exception("sina: not supported")

    async def get_sector_stocks(self, id: str) -> List[SectorStock]:
        start = time.perf_counter()
        # 兼容东财 BK 前缀板块 id:通过共享注册表查真实名称,再按名称匹配新浪节点
        if id.startswith("BK"):
            bk_name = sector_registry.lookup(id)
            if not bk_name:
                raise Exception(f"sina sectorStocks: unknown node id {id}")
            node = next((n for n in SINA_INDUSTRY_NODES if n["name"] == bk_name), None)
            concept_node = None
            if self._concept_nodes_cache:
                concept_node = next(
                    (n for n in self._concept_nodes_cache["nodes"] if n["name"] == bk_name),
                    None,
                )
            if node:
                id = node["id"]
            elif concept_node:
                id = concept_node["id"]
            else:
                raise Exception(
                    f"sina sectorStocks: unknown node id {id} (name={bk_name})"
                )
        node = next((n for n in SINA_INDUSTRY_NODES if n["id"] == id), None)
        concept_node = None
        if self._concept_nodes_cache:
            concept_node = next(
                (n for n in self._concept_nodes_cache["nodes"] if n["id"] == id),
                None,
            )
        if not node and not concept_node:
            raise Exception(f"sina sectorStocks: unknown node id {id}")
        is_concept = (not node) and (concept_node is not None)
        data = await self._fetch_all_concept_stocks() if is_concept else await self._fetch_all_industry_stocks()
        stocks = data.get(id)
        if not stocks:
            raise Exception(f"sina sectorStocks: no data for node {id}")
        try:
            gray_map = await gray_market_service.get_gray_map()
        except Exception:
            gray_map = {}
        self._record_latency(start)
        out: List[SectorStock] = []
        for s in stocks:
            code = parse_stock_code(str(s.get("code") or ""))
            gray = gray_map.get(code)
            bright_fund = float(gray.get("7") or 0) if gray else 0.0
            out.append(
                SectorStock(
                    code=code,
                    name=str(s.get("name") or ""),
                    price=float(s.get("trade") or 0),
                    change_percent=float(s.get("changepercent") or 0),
                    main_net=bright_fund if gray else 0.0,
                    gray_fund=float(gray.get("6") or 0) if gray else None,
                    bright_fund=bright_fund if gray else None,
                    main_with_gray=float(gray.get("8") or 0) if gray else None,
                    gray_activity=float(gray.get("11") or 0) if gray else None,
                    rank=int(gray.get("21") or 0) if gray else None,
                    in_gray_list=bool(gray),
                )
            )
        return out

    async def health_check(self) -> bool:
        try:
            await with_timeout(
                self._client.get(
                    QUOTE_URL + "sh000001",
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
