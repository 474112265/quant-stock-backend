"""因子计算引擎 - 真实数据

优先使用 stock.snapshot(列表接口一次获取),仅动量因子需取K线。
复刻自 E:\\量化2\\api\\engines\\factorEngine.ts
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence

from core.async_utils import map_limit
from core.helpers import clamp, round2
from core.types import Factors, Stock, StockSnapshot
from datasources.manager import data_source_manager

DEFAULT_WEIGHTS: Dict[str, float] = {
    "momentum": 0.25,
    "value": 0.20,
    "quality": 0.25,
    "growth": 0.15,
    "volume": 0.15,
}


async def calculate_factors(stock: Stock) -> Factors:
    """计算单只股票因子(0-100) - 异步,取K线算动量"""
    snap = stock.snapshot
    klines: List[Dict[str, float]] = []
    try:
        kl = await data_source_manager.get_kline(stock.code, 30)
        klines = [{"close": k.close, "volume": k.volume} for k in kl.data]
    except Exception:
        # K线取不到时,用快照涨跌幅近似动量
        pass
    return compute_factors_from_data(stock, snap, klines)


def compute_factors_from_data(
    stock: Stock,
    snap: Optional[StockSnapshot],
    klines: Sequence[Dict[str, float]],
) -> Factors:
    """纯函数:从已有数据计算因子(供回测引擎复用预取的K线)"""
    closes = [k["close"] for k in klines]

    # 动量:近20日涨幅 + 5日动量(K线),无K线时用快照当日涨跌幅近似
    momentum: float
    if len(closes) >= 20:
        ret20 = closes[-1] / closes[-20] - 1
        ret5 = (closes[-1] / closes[-5] - 1) if len(closes) >= 5 else 0
        momentum = clamp(50 + ret20 * 250 + ret5 * 150, 0, 100)
    else:
        change_pct = snap.change_percent if snap else 0
        momentum = clamp(50 + change_pct * 10, 0, 100)

    # 价值:低 PE/PB 得分高
    pe = snap.pe if snap else 0
    pb = snap.pb if snap else 0
    pe_score = clamp(100 - (pe - 8) * 2.5, 0, 100) if pe > 0 else 50
    pb_score = clamp(100 - (pb - 1) * 12, 0, 100) if pb > 0 else 50
    value = clamp(pe_score * 0.6 + pb_score * 0.4, 0, 100)

    # 质量:ROE(快照提供)
    roe = snap.roe if snap else 0
    quality = clamp((roe - 5) * 2.5, 0, 100)

    # 成长:快照无法提供营收增速,用质量+动量近似
    growth = clamp(quality * 0.5 + momentum * 0.3 + 25, 0, 100)

    # 量价:近5日均量比 + 涨幅
    last5 = list(klines[-5:]) if klines else []
    vols = [k["volume"] for k in last5]
    avg_vol = sum(vols) / max(len(vols), 1)
    total_vol20 = (
        sum(k["volume"] for k in klines[-20:]) / 20
        if len(closes) >= 20 and klines
        else avg_vol
    )
    vol_ratio = (avg_vol / total_vol20) if total_vol20 > 0 else 1
    ret5 = (closes[-1] / closes[-5] - 1) if len(closes) >= 5 else 0
    volume = clamp(50 + (vol_ratio - 1) * 100 + ret5 * 100, 0, 100)

    return Factors(
        momentum=round2(momentum, 1),
        value=round2(value, 1),
        quality=round2(quality, 1),
        growth=round2(growth, 1),
        volume=round2(volume, 1),
    )


def score_stock(
    stock: Stock,
    factors: Factors,
    weights: Dict[str, float] = DEFAULT_WEIGHTS,
) -> float:
    """综合评分(0-100)"""
    score = (
        factors.momentum * weights.get("momentum", DEFAULT_WEIGHTS["momentum"])
        + factors.value * weights.get("value", DEFAULT_WEIGHTS["value"])
        + factors.quality * weights.get("quality", DEFAULT_WEIGHTS["quality"])
        + factors.growth * weights.get("growth", DEFAULT_WEIGHTS["growth"])
        + factors.volume * weights.get("volume", DEFAULT_WEIGHTS["volume"])
    )
    return round2(score, 2)


async def rank_stocks(
    stocks: List[Stock],
    weights: Dict[str, float] = DEFAULT_WEIGHTS,
) -> List[Dict[str, Any]]:
    """对股票列表计算因子并排序(并发取K线,限流)"""
    async def _score(stock: Stock) -> Dict[str, Any]:
        factors = await calculate_factors(stock)
        score = score_stock(stock, factors, weights)
        return {"stock": stock, "score": score, "factors": factors}

    scored = await map_limit(stocks, 8, _score)
    # map_limit 失败留 None,过滤后再排序
    valid = [x for x in scored if x is not None]
    valid.sort(key=lambda x: x["score"], reverse=True)
    return valid
