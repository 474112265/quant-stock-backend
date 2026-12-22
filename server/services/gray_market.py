"""集中式灰盘(明暗盘)数据服务 —— 单例模式

数据来源:https://emrnweb.eastmoney.com/graymarket/home?appfenxiang=1
API 端点:https://quotederivates.eastmoney.com/datacenter/darktrade

字段映射(darktrade 返回的数组每项是一个对象,key 是字段编号):
  3=市场(0深/1沪) 4=代码 6=暗盘资金 7=明盘资金 8=主力净流入(含暗盘)
  11=暗盘活跃度 14=涨幅 16=名称 17=行业 18=概念 21=排名
"""
from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx

from core.types import GrayMarketData

# ── 常量 ──────────────────────────────────────────
GRAYMARKET_URL = "https://quotederivates.eastmoney.com/datacenter/darktrade"

GRAYMARKET_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Referer": "https://emrnweb.eastmoney.com/graymarket/home?appfenxiang=1",
    "Origin": "https://emrnweb.eastmoney.com",
    "Accept": "application/json, text/plain, */*",
    "gtoken": "",
    "rnprojectid": "emrn.GrayMarketRank",  # 必须小写
}

# 腾讯行情接口(用于补充市值数据,字段44=流通市值,字段45=总市值,单位:亿元)
# 验证: [72]=流通股本, [73]=总股本, [44]=[72]*价格/1e8, [45]=[73]*价格/1e8
TENCENT_QUOTE_URL = "https://qt.gtimg.cn/q="
TENCENT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Referer": "https://stockapp.finance.qq.com/",
}
MARKET_CAP_CACHE_TTL = 30.0  # 秒
TENCENT_BATCH_SIZE = 40  # 腾讯 API 单次查询股票数量上限

REQUEST_TIMEOUT = 8.0
MAX_RETRIES = 3
RETRY_BASE_DELAY = 1.0  # 秒
CACHE_TTL = 3.0  # 秒
MIN_FETCH_INTERVAL = 3.0  # 秒
MAX_PAGES = 60
FALLBACK_DAYS = 5
PAGE_SIZE = 100


# ── 数据结构 ──────────────────────────────────────────
class GrayCache:
    def __init__(self, date: str, map_data: Dict[str, dict], list_data: List[dict], ts: int):
        self.date = date  # YYYYMMDD
        self.map = map_data
        self.list = list_data
        self.ts = ts


class GrayServiceStats:
    def __init__(self):
        self.totalFetches: int = 0
        self.cacheHits: int = 0
        self.cacheMisses: int = 0
        self.errors: int = 0
        self.lastFetchDate: Optional[str] = None
        self.lastFetchTime: Optional[int] = None
        self.lastError: Optional[str] = None
        self.cachedItemCount: int = 0
        self.healthy: bool = False

    def to_dict(self) -> dict:
        return {
            "totalFetches": self.totalFetches,
            "cacheHits": self.cacheHits,
            "cacheMisses": self.cacheMisses,
            "errors": self.errors,
            "lastFetchDate": self.lastFetchDate,
            "lastFetchTime": self.lastFetchTime,
            "lastError": self.lastError,
            "cachedItemCount": self.cachedItemCount,
            "healthy": self.healthy,
        }


class GrayMarketService:
    """单例:暗盘数据 SWR 服务"""

    _instance: Optional["GrayMarketService"] = None

    def __init__(self):
        self._cache: Optional[GrayCache] = None
        self._inflight: Optional[asyncio.Future] = None
        self._inflight_lock = asyncio.Lock()
        self._stats = GrayServiceStats()
        self._last_seq: int = 0
        self._last_api_call_time: float = 0.0
        self._listeners: Dict[str, list] = {"update": [], "error": []}
        self._client = httpx.AsyncClient(timeout=REQUEST_TIMEOUT)
        # 市值缓存:code -> (total_market_cap, circulating_market_cap, ts)
        self._market_cap_cache: Dict[str, Tuple[float, float, float]] = {}
        self._market_cap_last_fetch: float = 0.0
        self._market_cap_inflight: Optional[asyncio.Future] = None

    @classmethod
    def get_instance(cls) -> "GrayMarketService":
        if cls._instance is None:
            cls._instance = GrayMarketService()
        return cls._instance

    # ── 日志 ──────────────────────────────────────────
    def _log(self, level: str, msg: str) -> None:
        ts = datetime.now().isoformat()
        prefix = f"[GrayMarketService] [{ts}]"
        if level == "error":
            print(f"{prefix} ERROR: {msg}", flush=True)
        elif level == "warn":
            print(f"{prefix} WARN: {msg}", flush=True)
        else:
            print(f"{prefix} {msg}", flush=True)

    # ── 事件通知 ──────────────────────────────────────
    def on(self, event: str, cb) -> None:
        self._listeners.setdefault(event, []).append(cb)

    def off(self, event: str, cb) -> None:
        if cb in self._listeners.get(event, []):
            self._listeners[event].remove(cb)

    def _emit(self, event: str) -> None:
        for cb in self._listeners.get(event, []):
            try:
                cb()
            except Exception:
                pass

    # ── 日期工具 ──────────────────────────────────────
    def _recent_trade_dates(self, n: int) -> List[str]:
        out: List[str] = []
        d = datetime.now()
        while len(out) < n:
            if d.weekday() < 5:
                out.append(d.strftime("%Y%m%d"))
            d -= __import__("datetime").timedelta(days=1)
        return out

    # ── 数据校验 ──────────────────────────────────────
    def _validate_item(self, it: Any) -> Tuple[bool, Optional[dict]]:
        if not it or not isinstance(it, dict):
            return False, None
        code = str(it.get("4", ""))
        if not code:
            return False, None
        name = str(it.get("16", ""))
        if not name:
            return False, None
        return True, it

    def _validate_item_integrity(self, it: dict) -> Tuple[bool, List[str]]:
        issues: List[str] = []
        gray_fund = float(it.get("6") or 0)
        bright_fund = float(it.get("7") or 0)
        change_percent = float(it.get("14") or 0) * 100
        rank = int(it.get("21") or 0)
        gray_activity = float(it.get("11") or 0)
        code = str(it.get("4", ""))

        if gray_fund < 0:
            issues.append(f"code {code}: grayFund={gray_fund} < 0")
        if bright_fund < 0:
            issues.append(f"code {code}: brightFund={bright_fund} < 0")
        if change_percent > 30 or change_percent < -30:
            issues.append(f"code {code}: changePercent={change_percent} 超出[-30,30]")
        if rank < 1:
            issues.append(f"code {code}: rank={rank} < 1")
        if gray_activity < 0 or gray_activity > 1:
            issues.append(f"code {code}: grayActivity={gray_activity} 不在[0,1]")
        return len(issues) == 0, issues

    # ── 重试机制 ──────────────────────────────────────
    async def _fetch_with_retry(self, fn, label: str):
        last_err: Optional[Exception] = None
        for attempt in range(MAX_RETRIES):
            try:
                return await fn()
            except Exception as err:
                last_err = err
                if attempt < MAX_RETRIES - 1:
                    delay = RETRY_BASE_DELAY * (2 ** attempt)
                    self._log("warn", f"{label} 第{attempt+1}次失败,{delay}s后重试: {err}")
                    await asyncio.sleep(delay)
        raise last_err or Exception(f"{label}: all retries failed")

    # ── 核心拉取 ──────────────────────────────────────
    async def _fetch_page(self, date: str, page: int) -> List[dict]:
        async def _do():
            res = await self._client.get(
                GRAYMARKET_URL,
                params={
                    "version": 100,
                    "cver": 100,
                    "date": date,
                    "StartPage": page,
                    "NumPerPage": PAGE_SIZE,
                    "sortflag": 6,
                    "desc": 1,
                    "market": "",
                    "datetype": "",
                },
                headers=GRAYMARKET_HEADERS,
                timeout=REQUEST_TIMEOUT,
            )
            text = res.content.decode("gbk", errors="ignore")
            try:
                obj = json.loads(text)
            except Exception:
                return []
            if obj.get("errid") != 0 or not isinstance(obj.get("data"), list):
                return []
            return obj["data"]

        return await self._fetch_with_retry(_do, f"fetchPage(date={date}, page={page})")

    async def _fetch_all_for_date(self, date: str) -> Tuple[Dict[str, dict], List[dict]]:
        map_data: Dict[str, dict] = {}
        list_data: List[dict] = []
        invalid_count = 0
        for page in range(1, MAX_PAGES + 1):
            items = await self._fetch_page(date, page)
            if not items:
                break
            for raw in items:
                ok, item = self._validate_item(raw)
                if not ok:
                    invalid_count += 1
                    continue
                code = str(item.get("4"))
                if code not in map_data:
                    map_data[code] = item
                    list_data.append(item)
            if len(items) < PAGE_SIZE:
                break
        if invalid_count > 0:
            self._log("warn", f"date={date} 跳过 {invalid_count} 条无效记录")
        return map_data, list_data

    # ── SWR 核心 ──────────────────────────────────────
    async def _stale_while_revalidate_fetch(self, force_refresh: bool = False) -> GrayCache:
        now_ms = int(time.time() * 1000)

        # 缓存未过期且非强制刷新,直接返回
        if not force_refresh and self._cache and (now_ms - self._cache.ts) < CACHE_TTL * 1000:
            self._stats.cacheHits += 1
            return self._cache

        stale_cache = self._cache
        can_call_api = (time.time() - self._last_api_call_time) >= MIN_FETCH_INTERVAL

        # 已有 inflight 进行中
        if self._inflight is not None and not self._inflight.done():
            if stale_cache:
                self._stats.cacheHits += 1
                return stale_cache
            return await self._inflight

        # 节流:距离上次调用不足 MIN_FETCH_INTERVAL 秒
        if not can_call_api:
            if stale_cache:
                self._stats.cacheHits += 1
                return stale_cache
            wait_time = MIN_FETCH_INTERVAL - (time.time() - self._last_api_call_time)
            await asyncio.sleep(max(0.0, wait_time))
            return await self._stale_while_revalidate_fetch(force_refresh)

        # 发起后台刷新
        self._stats.cacheMisses += 1
        self._last_api_call_time = time.time()

        async def _refresh():
            fresh = await self._do_fetch()
            self._cache = fresh
            return fresh

        self._inflight = asyncio.ensure_future(_refresh())

        def _clear(_fut):
            self._inflight = None

        self._inflight.add_done_callback(_clear)

        # 如果有过期缓存,立即返回(stale-while-revalidate 核心)
        if stale_cache:
            self._stats.cacheHits += 1
            return stale_cache

        # 没有过期缓存,必须等待请求完成
        try:
            return await self._inflight
        except Exception as err:
            self._log("warn", f"后台刷新失败: {err}")
            raise

    async def get_full_data(self, force_refresh: bool = False) -> GrayCache:
        return await self._stale_while_revalidate_fetch(force_refresh)

    async def _do_fetch(self) -> GrayCache:
        self._stats.totalFetches += 1
        dates = self._recent_trade_dates(FALLBACK_DAYS)
        for date in dates:
            try:
                map_data, list_data = await self._fetch_all_for_date(date)
                if list_data:
                    cache = GrayCache(date, map_data, list_data, int(time.time() * 1000))
                    self._cache = cache
                    self._last_seq += 1
                    self._stats.lastFetchDate = date
                    self._stats.lastFetchTime = cache.ts
                    self._stats.lastError = None
                    self._stats.healthy = True
                    self._stats.cachedItemCount = len(list_data)
                    self._log("info", f"成功拉取 {date} 暗盘数据:{len(list_data)} 条")
                    self._emit("update")
                    return cache
            except Exception as err:
                self._log("warn", f"date={date} 拉取失败: {err}")
                continue
        self._stats.errors += 1
        self._stats.healthy = False
        self._stats.lastError = f"最近 {FALLBACK_DAYS} 个交易日均无数据"
        self._emit("error")
        raise Exception("GrayMarketService: 最近交易日均无暗盘数据")

    # ── 公开 API ──────────────────────────────────────
    async def get_by_code(self, code: str) -> Optional[GrayMarketData]:
        if self._cache:
            hit = self._cache.map.get(code)
            if hit:
                cap_map = await self._fetch_market_caps([code])
                return self._map_item(hit, self._cache.date, cap_map.get(code))
        if self._inflight is not None:
            try:
                cache = await self._inflight
                hit = cache.map.get(code)
                if hit:
                    cap_map = await self._fetch_market_caps([code])
                    return self._map_item(hit, cache.date, cap_map.get(code))
            except Exception:
                pass
        return None

    async def get_top_list(self, limit: int = 30, bypass_cache: bool = False) -> List[GrayMarketData]:
        cache = await self.get_full_data(bypass_cache)
        # 取前 limit 名的代码,批量获取市值
        sorted_list = sorted(cache.list, key=lambda x: int(x.get("21") or 0))
        top_items = sorted_list[:limit]
        codes = [str(it.get("4", "")) for it in top_items if it.get("4")]
        cap_map = await self._fetch_market_caps(codes) if codes else {}
        items = [self._map_item(it, cache.date, cap_map.get(str(it.get("4", "")))) for it in top_items]
        items.sort(key=lambda x: x.rank)
        return items

    async def get_gray_map(self) -> Dict[str, dict]:
        if self._cache:
            return self._cache.map
        if self._inflight is not None:
            try:
                cache = await self._inflight
                return cache.map
            except Exception:
                pass
        return {}

    async def get_current_date(self) -> str:
        cache = await self.get_full_data()
        d = cache.date
        return f"{d[:4]}-{d[4:6]}-{d[6:8]}"

    async def preload(self) -> None:
        try:
            self._log("info", "开始预加载暗盘数据...")
            start = time.perf_counter()
            await self.get_full_data()
            self._log("info", f"预加载完成,耗时 {round((time.perf_counter() - start) * 1000)}ms")
        except Exception as err:
            self._log("warn", f"预加载失败(不影响运行): {err}")

    def is_healthy(self) -> bool:
        return self._stats.healthy

    def get_stats(self) -> dict:
        return self._stats.to_dict()

    def get_last_seq(self) -> int:
        return self._last_seq

    async def refresh(self) -> None:
        self._cache = None
        await self.get_full_data()

    # ── 市值数据补充 ──────────────────────────────────
    async def _fetch_market_caps(self, codes: List[str]) -> Dict[str, Tuple[float, float]]:
        """批量获取股票总市值和流通市值(单位:元)

        使用腾讯行情 API(qt.gtimg.cn),字段44=流通市值,字段45=总市值,单位:亿元。
        (验证: [72]=流通股本, [73]=总股本, [44]=[72]*价格/1e8, [45]=[73]*价格/1e8)
        腾讯 API 支持批量查询,且比 eastmoney push2 更稳定。
        返回值单位转换为元(×1e8),与后端 GrayMarketData 约定一致。
        每个代码独立缓存(MARKET_CAP_CACHE_TTL 秒),未缓存或过期的代码批量拉取。
        """
        if not codes:
            return {}
        now = time.time()

        # 构建腾讯代码格式: 6xx -> sh, 0xx/3xx -> sz
        def _to_tencent_code(c: str) -> str:
            if not c:
                return ""
            if c.startswith("6"):
                return "sh" + c
            return "sz" + c

        # 从缓存取未过期的代码
        result_map: Dict[str, Tuple[float, float]] = {}
        uncached: List[str] = []
        for c in codes:
            if not c:
                continue
            hit = self._market_cap_cache.get(c)
            if hit and (now - hit[2]) < MARKET_CAP_CACHE_TTL:
                result_map[c] = (hit[0], hit[1])
            else:
                uncached.append(c)

        if not uncached:
            return result_map

        # 分批查询(每批最多 TENCENT_BATCH_SIZE 只)
        for i in range(0, len(uncached), TENCENT_BATCH_SIZE):
            batch = uncached[i : i + TENCENT_BATCH_SIZE]
            tencent_codes = [_to_tencent_code(c) for c in batch]
            query = ",".join(tencent_codes)
            try:
                res = await self._client.get(
                    TENCENT_QUOTE_URL + query,
                    headers=TENCENT_HEADERS,
                    timeout=REQUEST_TIMEOUT,
                )
                text = res.content.decode("gbk", errors="ignore")
                # 解析响应: v_sh600519="field0~field1~..."; v_sz000001="...";
                for stock_str in text.split(";"):
                    stock_str = stock_str.strip()
                    if not stock_str or "=" not in stock_str:
                        continue
                    eq_idx = stock_str.find("=")
                    key = stock_str[:eq_idx]  # v_sh600519
                    # 提取代码: v_sh600519 -> 600519
                    code = key.replace("v_", "").replace("sh", "").replace("sz", "")
                    val = stock_str[eq_idx + 2 : -1]  # 去掉 =" 和 "
                    parts = val.split("~")
                    if len(parts) < 46:
                        continue
                    try:
                        # 字段44=流通市值, 字段45=总市值, 单位:亿元 -> 转为元
                        circ_yi = float(parts[44] or 0)
                        total_yi = float(parts[45] or 0)
                        total_yuan = total_yi * 1e8
                        circ_yuan = circ_yi * 1e8
                        result_map[code] = (total_yuan, circ_yuan)
                        self._market_cap_cache[code] = (total_yuan, circ_yuan, now)
                    except (ValueError, IndexError):
                        continue
            except Exception as err:
                self._log("warn", f"腾讯市值获取失败(batch {i}): {err}")
                continue

        return result_map

    # ── 数据映射 ──────────────────────────────────────
    def _map_item(
        self,
        it: dict,
        date_str: str,
        market_cap: Optional[Tuple[float, float]] = None,
    ) -> GrayMarketData:
        ymd = f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}"
        total_cap = 0.0
        circ_cap = 0.0
        if market_cap:
            total_cap, circ_cap = market_cap
        return GrayMarketData(
            code=str(it.get("4", "")),
            name=str(it.get("16", "")),
            date=ymd,
            market="sh" if it.get("3") == 1 else "sz",
            industry=str(it.get("17", "")),
            concept=str(it.get("18", "")),
            change_percent=float(it.get("14") or 0) * 100,
            gray_fund=float(it.get("6") or 0),
            bright_fund=float(it.get("7") or 0),
            main_with_gray=float(it.get("8") or 0),
            gray_activity=float(it.get("11") or 0),
            rank=int(it.get("21") or 0),
            ts=int(time.time() * 1000),
            total_market_cap=total_cap,
            circulating_market_cap=circ_cap,
        )


gray_market_service = GrayMarketService.get_instance()
