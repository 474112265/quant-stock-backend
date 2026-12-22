"""策略库 - 8 种选股策略 + 自动匹配(真实数据,异步)

过滤用 stock.snapshot(列表接口已附带),评分用 calculateFactors(取K线)
复刻自 E:\\量化2\\api\\engines\\strategies.ts
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional

from core.async_utils import map_limit
from core.helpers import clamp, get_board, round2
from core.types import Board, MarketTemperature, ScoredStock, Stock, StrategyParam
from engines.factor import DEFAULT_WEIGHTS, calculate_factors, compute_factors_from_data, score_stock

DEFAULT_PARAM: StrategyParam = StrategyParam(
    momentumWeight=0.25,
    valueWeight=0.20,
    qualityWeight=0.25,
    growthWeight=0.15,
    volumeWeight=0.15,
    minMarketCap=0,
    minVolume=0,
    maxPe=200,
    maxPb=30,
    excludeSt=True,
    excludeNew=False,
    boards=[Board.MAIN, Board.SME, Board.GEM, Board.STAR],
    stockCount=10,
)


def _get_boards(params: StrategyParam) -> Optional[List[Board]]:
    return params.boards


def apply_filters(stocks: List[Stock], params: StrategyParam) -> List[Stock]:
    """应用过滤条件(同步,使用列表接口附带的快照)"""
    boards = _get_boards(params)
    out: List[Stock] = []
    for s in stocks:
        if params.exclude_st and s.is_st:
            continue
        if params.exclude_new:
            try:
                list_year = int(s.list_date[:4])
            except (ValueError, IndexError):
                list_year = 1900
            if list_year >= datetime.now().year - 1:
                continue
        if boards:
            if get_board(s.code) not in boards:
                continue
        # 市值过滤: 仅当数据有效时过滤(0 表示未知)
        if params.min_market_cap and s.market_cap > 0 and s.market_cap < params.min_market_cap * 1e8:
            continue
        snap = s.snapshot
        pe = snap.pe if snap else 0
        pb = snap.pb if snap else 0
        vol = snap.volume if snap else 0
        # PE/PB 过滤: 仅当数据有效时过滤(0 表示未知)
        if params.max_pe and pe > 0 and pe > params.max_pe:
            continue
        if params.max_pb and pb > 0 and pb > params.max_pb:
            continue
        # 成交量过滤: 仅当数据有效时过滤(0 表示未知)
        if params.min_volume and vol > 0 and vol < params.min_volume:
            continue
        out.append(s)
    return out


def _build_weights(p: StrategyParam) -> Dict[str, float]:
    return {
        "momentum": p.momentum_weight if p.momentum_weight is not None else DEFAULT_WEIGHTS["momentum"],
        "value": p.value_weight if p.value_weight is not None else DEFAULT_WEIGHTS["value"],
        "quality": p.quality_weight if p.quality_weight is not None else DEFAULT_WEIGHTS["quality"],
        "growth": p.growth_weight if p.growth_weight is not None else DEFAULT_WEIGHTS["growth"],
        "volume": p.volume_weight if p.volume_weight is not None else DEFAULT_WEIGHTS["volume"],
    }


async def evaluate_common(
    stocks: List[Stock],
    params: StrategyParam,
    weights_override: Dict[str, float],
) -> List[ScoredStock]:
    """通用评估:过滤 + 两阶段评分(快照粗排 + K线精排) + 排序 + 截断"""
    filtered = apply_filters(stocks, params)
    weights = {**_build_weights(params), **weights_override}
    # 归一化权重
    total = sum(weights.values()) or 1
    norm = {k: v / total for k, v in weights.items()}
    stock_count = params.stock_count or 10

    # 第一阶段:用快照数据快速粗排,取 top_candidates
    top_candidates = max(stock_count * 10, 100)
    if len(filtered) <= top_candidates:
        candidates = filtered
    else:
        quick_scored: List[tuple] = []
        for s in filtered:
            snap = s.snapshot
            factors = compute_factors_from_data(s, snap, [])
            score = score_stock(s, factors, norm)
            quick_scored.append((score, s))
        quick_scored.sort(key=lambda x: x[0], reverse=True)
        candidates = [s for _, s in quick_scored[:top_candidates]]

    # 第二阶段:对候选股请求 K 线精确评分
    async def _score(stock: Stock) -> ScoredStock:
        factors = await calculate_factors(stock)
        score = score_stock(stock, factors, norm)
        return ScoredStock(stock=stock, score=score, factors=factors)

    scored_raw = await map_limit(candidates, 16, _score)
    scored = [x for x in scored_raw if x is not None]
    scored.sort(key=lambda x: x.score, reverse=True)
    return scored[:stock_count]


# —— 8 个策略 ——
class Strategy:
    """策略定义 + 评估函数"""

    id: str
    name: str
    description: str
    category: str
    default_params: StrategyParam
    evaluate: Callable[[List[Stock], StrategyParam], Awaitable[List[ScoredStock]]]

    def __init__(
        self,
        id: str,
        name: str,
        description: str,
        category: str,
        default_params: StrategyParam,
        evaluate: Callable[[List[Stock], StrategyParam], Awaitable[List[ScoredStock]]],
    ):
        self.id = id
        self.name = name
        self.description = description
        self.category = category
        self.default_params = default_params
        self.evaluate = evaluate


def _merge_param(base: StrategyParam, **overrides) -> StrategyParam:
    """生成新的 StrategyParam(只覆盖非 None 字段)

    使用 by_alias=True 以 camelCase 键名 dump,避免与 overrides 的 camelCase 键冲突,
    同时 CamelModel 配置 extra='allow' 会让 snake_case 与 camelCase 共存导致重复字段。
    """
    data = base.model_dump(exclude_none=True, by_alias=True)
    for k, v in overrides.items():
        if v is not None:
            data[k] = v
    return StrategyParam(**data)


async def _momentum_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"momentum": 0.5, "volume": 0.25})


momentum_strategy = Strategy(
    id="momentum",
    name="动量突破",
    description="追踪价格与成交量的强势突破,捕捉主升浪",
    category="momentum",
    default_params=_merge_param(DEFAULT_PARAM, momentumWeight=0.5, volumeWeight=0.25),
    evaluate=_momentum_evaluate,
)


async def _value_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"value": 0.55})


value_strategy = Strategy(
    id="value",
    name="价值低估",
    description="低 PE/PB 估值修复,安全边际优先",
    category="value",
    default_params=_merge_param(DEFAULT_PARAM, valueWeight=0.55, maxPe=25, maxPb=2),
    evaluate=_value_evaluate,
)


async def _quality_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"quality": 0.55})


quality_strategy = Strategy(
    id="quality",
    name="优质蓝筹",
    description="高 ROE、稳健盈利的头部龙头公司",
    category="quality",
    default_params=_merge_param(DEFAULT_PARAM, qualityWeight=0.55),
    evaluate=_quality_evaluate,
)


async def _growth_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"growth": 0.5, "quality": 0.2})


growth_strategy = Strategy(
    id="growth",
    name="高成长",
    description="营收高速增长的高弹性标的",
    category="growth",
    default_params=_merge_param(DEFAULT_PARAM, growthWeight=0.5, qualityWeight=0.2),
    evaluate=_growth_evaluate,
)


async def _volume_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"volume": 0.45, "momentum": 0.3})


volume_strategy = Strategy(
    id="volume",
    name="量价齐升",
    description="放量上涨,主力资金活跃介入",
    category="volume",
    default_params=_merge_param(DEFAULT_PARAM, volumeWeight=0.45, momentumWeight=0.3),
    evaluate=_volume_evaluate,
)


async def _reversal_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    """反转:动量低(超跌) + 价值支撑 + 放量"""
    filtered = apply_filters(stocks, params)
    stock_count = params.stock_count or 10

    async def _score(stock: Stock) -> ScoredStock:
        factors = await calculate_factors(stock)
        score = clamp(
            (100 - factors.momentum) * 0.4 + factors.value * 0.3 + factors.volume * 0.3,
            0,
            100,
        )
        return ScoredStock(stock=stock, score=round2(score * 100) / 100, factors=factors)

    scored_raw = await map_limit(filtered, 8, _score)
    scored = [x for x in scored_raw if x is not None]
    scored.sort(key=lambda x: x.score, reverse=True)
    return scored[:stock_count]


reversal_strategy = Strategy(
    id="reversal",
    name="超跌反转",
    description="超跌后的反弹机会,逆向布局",
    category="reversal",
    default_params=_merge_param(DEFAULT_PARAM, valueWeight=0.3, volumeWeight=0.3),
    evaluate=_reversal_evaluate,
)


async def _trend_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {"momentum": 0.4, "quality": 0.3})


trend_strategy = Strategy(
    id="trend",
    name="趋势跟踪",
    description="均线多头排列,顺势而为",
    category="trend",
    default_params=_merge_param(DEFAULT_PARAM, momentumWeight=0.4, qualityWeight=0.3),
    evaluate=_trend_evaluate,
)


async def _composite_evaluate(stocks: List[Stock], params: StrategyParam) -> List[ScoredStock]:
    return await evaluate_common(stocks, params, {})


composite_strategy = Strategy(
    id="composite",
    name="综合策略",
    description="多因子加权综合评分,均衡配置",
    category="composite",
    default_params=DEFAULT_PARAM,
    evaluate=_composite_evaluate,
)


STRATEGIES: List[Strategy] = [
    composite_strategy,
    momentum_strategy,
    value_strategy,
    quality_strategy,
    growth_strategy,
    volume_strategy,
    reversal_strategy,
    trend_strategy,
]


def get_strategy(id: str) -> Optional[Strategy]:
    for s in STRATEGIES:
        if s.id == id:
            return s
    return None


def auto_match_strategy(temp: MarketTemperature) -> Strategy:
    """根据市场温度自动匹配最优策略"""
    score = temp.score
    if score >= 70:
        return momentum_strategy  # hot: 追动量
    if score >= 55:
        return growth_strategy  # warm: 追成长
    if score >= 40:
        return composite_strategy  # cool: 综合
    return reversal_strategy  # cold: 超跌反转
