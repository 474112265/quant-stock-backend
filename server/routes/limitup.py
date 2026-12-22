"""连板天梯路由 - 真实涨停股池 + 次日打板建议

数据全部来自东方财富 clist/stock/get/K线接口
复刻自 E:\\量化2\\api\\routes\\limitup.ts
"""
from __future__ import annotations

import logging
import time
from collections import defaultdict
from datetime import datetime

from fastapi import APIRouter, Query

from core.helpers import clamp, round2
from core.types import (
    LimitUpGroup,
    LimitUpLadderResponse,
    LimitUpRecommendItem,
    LimitUpRecommendResponse,
    LimitUpScoreDetail,
)
from datasources.manager import data_source_manager

router = APIRouter()
logger = logging.getLogger(__name__)


def _today_str() -> str:
    d = datetime.now()
    return f"{d.year}{d.month:02d}{d.day:02d}"


def _validate_limit_up_pool(stocks: list, source: str) -> dict:
    """涨停股池数据完整性校验

    返回校验结果字典,包含:
    - total: 总涨停数
    - max_ladder: 最高连板
    - warnings: 警告列表
    - passed: 是否通过基础校验
    """
    warnings = []
    total = len(stocks)

    if total == 0:
        warnings.append("涨停股数为0,可能数据源异常")
        return {"total": 0, "max_ladder": 0, "warnings": warnings, "passed": False}

    if total < 10:
        warnings.append(f"涨停股数仅 {total} 只,明显低于正常水平,可能股票范围配置不全")

    max_ladder = max((s.limit_up_count for s in stocks), default=0)

    if max_ladder <= 1:
        warnings.append("最高连板 <= 1,连板计算可能存在问题")

    one_word_count = sum(1 for s in stocks if s.is_one_word)
    if total > 20 and one_word_count == 0:
        warnings.append("涨停股超过20只但无一字板,一字板判断可能有问题")

    seal_zero = sum(1 for s in stocks if s.seal_amount <= 0)
    if seal_zero > total * 0.5:
        warnings.append(f"超过半数({seal_zero}/{total})股票封单金额为0,封单数据可能异常")

    codes = [s.code for s in stocks]
    if len(codes) != len(set(codes)):
        warnings.append("存在重复股票代码,数据可能有重复")

    passed = len(warnings) == 0
    return {
        "total": total,
        "max_ladder": max_ladder,
        "one_word_count": one_word_count,
        "source": source,
        "warnings": warnings,
        "passed": passed,
    }


def _compute_score(
    s,
    market_sentiment: float,
) -> tuple:
    """次日连板概率预测(多维度)

    综合考虑:封单强度、市场情绪、连板衰减、换手率适配度、一字板加分
    """
    # 1. 封单强度:封单金额 / 成交额(0-1,越大越易连板)
    seal_strength = clamp(s.seal_amount / s.amount, 0, 1) if s.amount > 0 else 0.5
    # 2. 连板衰减:钟形曲线,3-4 板为最佳连板区间
    ladder_decay = 0.6 + 0.4 * (2.71828 ** (-(((s.limit_up_count - 3.5) ** 2) / 8)))
    # 3. 换手率适配度:5%-15% 为最佳区间
    if s.turnover < 5:
        turnover_fit = 0.6 + s.turnover / 5 * 0.3
    elif s.turnover <= 15:
        turnover_fit = 0.9 + (1 - abs(s.turnover - 10) / 5) * 0.1
    else:
        turnover_fit = clamp(1 - (s.turnover - 15) / 30, 0.4, 0.9)
    # 4. 一字板加分
    one_word_bonus = 1.20 if s.is_one_word else 1.0
    # 5. 综合概率:基准 0.42
    base_rate = 0.42
    seal_w = 0.7 + seal_strength * 0.3
    sentiment_w = 0.75 + market_sentiment * 0.25
    turnover_w = 0.7 + turnover_fit * 0.3
    probability = clamp(
        base_rate * seal_w * sentiment_w * ladder_decay * turnover_w * one_word_bonus * 100,
        5,
        95,
    )
    level = "high" if probability >= 60 else "medium" if probability >= 35 else "low"
    return (
        round2(probability, 1),
        level,
        LimitUpScoreDetail(
            sealStrength=round2(seal_strength, 3),
            marketSentiment=round2(market_sentiment, 3),
            ladderDecay=round2(ladder_decay, 3),
            turnoverFit=round2(turnover_fit, 3),
        ),
    )


@router.get("/ladder")
async def get_ladder(
    date: str = Query(default=None),
    filterST: bool = Query(default=True),
):
    """连板天梯:按连板高度分组的所有涨停股

    query: date?(YYYYMMDD), filterST?(默认 true,过滤 ST 股)
    """
    start = time.perf_counter()
    try:
        actual_date = date or _today_str()
        result = await data_source_manager.get_limit_up_pool()
        stocks = result.data
        if filterST:
            stocks = [s for s in stocks if "ST" not in s.name]

        validation = _validate_limit_up_pool(stocks, result.source)
        if validation["warnings"]:
            logger.warning(
                f"[limitup] 数据校验警告: {validation['warnings']} | "
                f"total={validation['total']} max_ladder={validation['max_ladder']} "
                f"source={validation['source']}"
            )

        # 按连板数分组(降序)
        group_map: dict[int, list] = defaultdict(list)
        for s in stocks:
            group_map[s.limit_up_count].append(s)
        groups = [
            LimitUpGroup(ladder=ladder, count=len(lst), stocks=lst)
            for ladder, lst in sorted(group_map.items(), key=lambda x: x[0], reverse=True)
        ]
        max_ladder = groups[0].ladder if groups else 0
        response = LimitUpLadderResponse(
            date=actual_date,
            total=len(stocks),
            limitUpCount=len(stocks),
            maxLadder=max_ladder,
            groups=groups,
        )
        return {
            "success": True,
            "data": response,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": result.source,
            "cacheHit": result.cache_hit,
            "validation": {
                "passed": validation["passed"],
                "warnings": validation["warnings"],
                "total": validation["total"],
                "maxLadder": validation["max_ladder"],
                "oneWordCount": validation.get("one_word_count", 0),
            },
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }


@router.get("/recommend")
async def get_recommend(
    top: int = Query(default=20),
    date: str = Query(default=None),
    filterST: bool = Query(default=True),
):
    """次日打板建议:基于连板概率的多维度预测"""
    start = time.perf_counter()
    try:
        top_n = clamp(int(top), 1, 100)
        actual_date = date or _today_str()

        # 并发获取涨停股池与市场温度
        import asyncio

        pool_task = asyncio.ensure_future(data_source_manager.get_limit_up_pool())
        temp_task = asyncio.ensure_future(
            data_source_manager.get_market_temperature()
        )
        results = await asyncio.gather(
            pool_task, temp_task, return_exceptions=True
        )
        pool_res = results[0]
        temp_res = results[1] if not isinstance(results[1], Exception) else None
        if isinstance(pool_res, Exception) or pool_res is None:
            return {
                "success": False,
                "error": "涨停股池获取失败" if isinstance(pool_res, Exception) else "无数据",
                "costMs": round((time.perf_counter() - start) * 1000),
            }

        stocks = pool_res.data
        if filterST:
            stocks = [s for s in stocks if "ST" not in s.name]
        sentiment = temp_res.data.sentiment if temp_res and temp_res.data else 50
        market_sentiment = clamp(sentiment / 100, 0, 1)

        items: List[LimitUpRecommendItem] = []
        for s in stocks:
            probability, level, detail = _compute_score(s, market_sentiment)
            items.append(
                LimitUpRecommendItem(
                    **s.model_dump(by_alias=True),
                    probability=probability,
                    level=level,
                    scoreDetail=detail,
                )
            )
        # 按概率降序,封单金额次之
        items.sort(key=lambda x: (-x.probability, -x.seal_amount))
        top_items = items[:top_n]

        response = LimitUpRecommendResponse(
            date=actual_date,
            marketSentiment=round(market_sentiment * 100),
            recommendCount=len(top_items),
            list=top_items,
        )
        return {
            "success": True,
            "data": response,
            "costMs": round((time.perf_counter() - start) * 1000),
            "dataSource": pool_res.source,
            "cacheHit": pool_res.cache_hit,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
