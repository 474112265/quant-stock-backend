"""股票相关路由

复刻自 E:\\量化2\\api\\routes\\stock.ts
"""
from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Dict, List, Optional

import httpx
from fastapi import APIRouter, Query

from core.helpers import clamp, get_board, get_exchange_prefix, parse_stock_code, round2
from core.types import (
    AbnormalLevel,
    AbnormalMoveData,
    AbnormalRecord,
    DeviationPoint,
    KLine,
)
from datasources.manager import data_source_manager
from services.gray_market import gray_market_service

router = APIRouter()

# 搜索接口配置
SEARCH_URL = "https://searchapi.eastmoney.com/api/suggest/get"
SEARCH_HEADERS = {"Referer": "https://www.eastmoney.com", "User-Agent": "Mozilla/5.0"}


@router.get("/list")
async def get_stock_list(
    sector: str = Query(default=None),
    keyword: str = Query(default=None),
    page: int = Query(default=1, ge=1, le=50),
    pageSize: int = Query(default=50, ge=1, le=200),
):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_stock_list()
        stocks = result.data
        if sector:
            stocks = [s for s in stocks if s.sector == sector]
        if keyword:
            stocks = [
                s for s in stocks
                if keyword in s.code or keyword in s.name
            ]
        total = len(stocks)
        paged = stocks[(page - 1) * pageSize : page * pageSize]
        return {
            "success": True,
            "data": {"list": paged, "total": total, "page": page, "pageSize": pageSize},
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/quote/{code}")
async def get_quote(code: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_quote(code)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/kline/{code}")
async def get_kline(code: str, days: int = Query(default=120, ge=1, le=500)):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_kline(code, days)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/minute/{code}")
async def get_minute(code: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_minute(code)
        data = result.data or []
        # 从首个涨跌幅非零的数据点反推昨收价,确保分时图基准线准确
        pre_close = 0.0
        for item in data:
            if item.price > 0 and abs(item.change_percent) > 0.001:
                pre_close = round(item.price / (1 + item.change_percent / 100), 4)
                break
        if pre_close <= 0 and data:
            pre_close = data[0].price
        return {
            "success": True,
            "data": data,
            "preClose": pre_close,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/finance/{code}")
async def get_finance(code: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_finance(code)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/moneyflow/{code}")
async def get_moneyflow(code: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_money_flow(code)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/graymarket/stats")
async def graymarket_stats():
    return {"success": True, "data": gray_market_service.get_stats()}


@router.post("/graymarket/refresh")
async def graymarket_refresh():
    start = time.perf_counter()
    try:
        await gray_market_service.refresh()
        return {
            "success": True,
            "data": gray_market_service.get_stats(),
            "costMs": round((time.perf_counter() - start) * 1000),
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/graymarket/list")
async def graymarket_list():
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_gray_market_list()
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/graymarket/{code}")
async def graymarket_by_code(code: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_gray_market(code)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/sectorstocks/{sector_id}")
async def get_sector_stocks(sector_id: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_sector_stocks(sector_id)
        return {
            "success": True,
            "data": result.data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


def _calculate_abnormal_move(
    stock_kline: List[KLine],
    index_kline: List[KLine],
    code: str,
    is_st: bool,
) -> AbnormalMoveData:
    """计算个股异动监测数据"""
    abnormal_threshold = 15 if is_st else 20

    # 基准指数:深市用深证成指,沪市/北交所默认用上证指数
    pure_code = parse_stock_code(code)
    prefix = get_exchange_prefix(pure_code)
    index_code = "sz399001" if prefix == "sz" else "sh000001"
    index_name = "深证成指" if prefix == "sz" else "上证指数"

    # 按日期对齐指数
    index_map: Dict[str, KLine] = {k.date: k for k in index_kline}

    deviations: List[DeviationPoint] = []
    for i in range(1, len(stock_kline)):
        cur = stock_kline[i]
        prev = stock_kline[i - 1]
        idx_cur = index_map.get(cur.date)
        idx_prev = index_map.get(prev.date)
        if not idx_cur or not idx_prev:
            continue
        if prev.close == 0 or idx_prev.close == 0:
            continue
        stock_change = (cur.close - prev.close) / prev.close * 100
        index_change = (idx_cur.close - idx_prev.close) / idx_prev.close * 100
        deviation = stock_change - index_change
        deviations.append(
            DeviationPoint(
                date=cur.date,
                stockChange=round2(stock_change, 2),
                indexChange=round2(index_change, 2),
                deviation=round2(deviation, 2),
            )
        )

    # 最近 3 日累计偏离值
    three_day_points = deviations[-3:]
    three_day_deviation = round2(sum(p.deviation for p in three_day_points), 2)

    # 最近 4 日同向偏离
    last4 = deviations[-4:]
    four_day_same_direction = "none"
    four_day_same_direction_count = 0
    four_day_deviation = 0.0
    if last4:
        four_day_deviation = round2(sum(p.deviation for p in last4), 2)
        recent = last4[-1]
        direction = "up" if recent.deviation > 0 else "down" if recent.deviation < 0 else "none"
        if direction != "none":
            cnt = 1
            for j in range(len(last4) - 2, -1, -1):
                d = "up" if last4[j].deviation > 0 else "down" if last4[j].deviation < 0 else "none"
                if d == direction:
                    cnt += 1
                else:
                    break
            four_day_same_direction_count = cnt
            if cnt >= 4:
                four_day_same_direction = direction

    # 最近 10 日累计偏离值
    ten_day_points = deviations[-10:]
    ten_day_deviation = round2(sum(p.deviation for p in ten_day_points), 2)

    # 严重异动阈值
    severe_threshold = 100 if ten_day_deviation >= 0 else 50
    ten_day_severe = ten_day_deviation >= 100 or ten_day_deviation <= -50

    abs_three = abs(three_day_deviation)
    abs_four = abs(four_day_deviation)
    abnormal_triggered = (
        abs_three >= abnormal_threshold
        or (four_day_same_direction != "none" and abs_four >= abnormal_threshold)
    )
    warning_triggered = (
        abs_three >= abnormal_threshold * 0.8
        or (four_day_same_direction_count >= 4 and abs_four >= abnormal_threshold * 0.8)
    )

    if ten_day_severe:
        status = AbnormalLevel.SEVERE
    elif abnormal_triggered:
        status = AbnormalLevel.ABNORMAL
    elif warning_triggered:
        status = AbnormalLevel.WARNING
    else:
        status = AbnormalLevel.NORMAL

    # 历史异动记录
    history_raw: List[AbnormalRecord] = []
    severity_rank = {"severe": 3, "sameDirection": 2, "abnormal": 1}
    for i in range(len(deviations)):
        date = deviations[i].date
        # 3 日异常波动
        if i >= 2:
            win = deviations[i - 2 : i + 1]
            sum_dev = round2(sum(p.deviation for p in win), 2)
            if abs(sum_dev) >= abnormal_threshold:
                history_raw.append(
                    AbnormalRecord(
                        date=date,
                        type="abnormal",
                        description=f"连续3日累计偏离值 {sum_dev}% 达到异动阈值±{abnormal_threshold}%",
                        deviation=sum_dev,
                        direction="up" if sum_dev >= 0 else "down",
                    )
                )
        # 4 日同向异动
        if i >= 3:
            win = deviations[i - 3 : i + 1]
            sum_dev = round2(sum(p.deviation for p in win), 2)
            all_up = all(p.deviation > 0 for p in win)
            all_down = all(p.deviation < 0 for p in win)
            if (all_up or all_down) and abs(sum_dev) >= abnormal_threshold:
                history_raw.append(
                    AbnormalRecord(
                        date=date,
                        type="sameDirection",
                        description=f"连续4日同向偏离,累计 {sum_dev}%",
                        deviation=sum_dev,
                        direction="up" if sum_dev >= 0 else "down",
                    )
                )
        # 10 日严重异常波动
        if i >= 9:
            win = deviations[i - 9 : i + 1]
            sum_dev = round2(sum(p.deviation for p in win), 2)
            if sum_dev >= 100 or sum_dev <= -50:
                history_raw.append(
                    AbnormalRecord(
                        date=date,
                        type="severe",
                        description=f"连续10日累计偏离值 {sum_dev}% 达到严重异动阈值",
                        deviation=sum_dev,
                        direction="up" if sum_dev >= 0 else "down",
                    )
                )
    # 同一日期保留最高级别记录,按日期倒序保留最近 10 条
    by_date: Dict[str, AbnormalRecord] = {}
    for rec in history_raw:
        existing = by_date.get(rec.date)
        if not existing or severity_rank[rec.type] > severity_rank[existing.type]:
            by_date[rec.date] = rec
    history = sorted(by_date.values(), key=lambda x: x.date, reverse=True)[:10]

    remaining_to_abnormal = max(0, abnormal_threshold - abs_three)
    remaining_to_severe = max(0, severe_threshold - abs(ten_day_deviation))

    return AbnormalMoveData(
        code=code,
        status=status,
        isSt=is_st,
        threeDayDeviation=three_day_deviation,
        threeDayPoints=three_day_points,
        fourDaySameDirection=four_day_same_direction,
        fourDaySameDirectionCount=four_day_same_direction_count,
        fourDayDeviation=four_day_deviation,
        tenDayDeviation=ten_day_deviation,
        abnormalThreshold=abnormal_threshold,
        severeThreshold=severe_threshold,
        remainingToAbnormal=remaining_to_abnormal,
        remainingToSevere=remaining_to_severe,
        history=history,
        indexCode=index_code,
        indexName=index_name,
        ts=int(time.time() * 1000),
    )


@router.get("/abnormal/{code}")
async def get_abnormal(code: str):
    """个股异动监测"""
    start = time.perf_counter()
    try:
        pure_code = parse_stock_code(code)
        prefix = get_exchange_prefix(pure_code)
        index_code = "sz399001" if prefix == "sz" else "sh000001"

        import asyncio

        quote_task = asyncio.ensure_future(
            data_source_manager.get_quote(code)
        )

        kline_result = await data_source_manager.get_kline(code, 30)
        index_result = await data_source_manager.get_kline(index_code, 30)

        is_st = False
        try:
            quote_result = await quote_task
            if quote_result and quote_result.data and "ST" in quote_result.data.name:
                is_st = True
        except Exception:
            pass

        data = _calculate_abnormal_move(kline_result.data, index_result.data, code, is_st)
        return {
            "success": True,
            "data": data,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": kline_result.source,
            "cacheHit": kline_result.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/search")
async def search(
    keyword: str = Query(default=""),
    limit: int = Query(default=10, ge=1, le=30),
):
    """股票搜索(代码/名称/拼音)"""
    start = time.perf_counter()
    try:
        kw = (keyword or "").strip()
        if not kw:
            return {"success": True, "data": [], "costMs": 0}
        # 调用东方财富搜索建议 API
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get(
                SEARCH_URL,
                params={"input": kw, "type": "14", "count": limit * 2, "market": "0"},
                headers=SEARCH_HEADERS,
                timeout=5.0,
            )
        data = r.json() or {}
        raw = ((data.get("QuotationCodeTable") or {}).get("Data")) or []
        out = []
        for it in raw:
            if not it or it.get("Classify") != "AStock" or not it.get("Code"):
                continue
            quote_id = str(it.get("QuoteID") or "")
            prefix = quote_id.split(".")[0] if "." in quote_id else ""
            out.append(
                {
                    "code": str(it.get("Code", "")),
                    "name": str(it.get("Name", "")),
                    "pinyin": str(it.get("PinYin", "")),
                    "market": "sh" if prefix == "1" else "sz",
                    "board": get_board(str(it.get("Code", ""))),
                    "quoteId": quote_id,
                }
            )
            if len(out) >= limit:
                break
        return {
            "success": True,
            "data": out,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
