"""量化选股平台 - 共享类型定义 (Pydantic v2)"""
from __future__ import annotations

from enum import Enum
from typing import Any, Generic, List, Optional, TypeVar, Union

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel


class CamelModel(BaseModel):
    """camelCase 序列化基类,与前端 TS 契约对齐"""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="allow",
    )


class Board(str, Enum):
    MAIN = "main"
    SME = "sme"
    GEM = "gem"
    STAR = "star"
    BSE = "bse"


class StockSnapshot(CamelModel):
    price: float = 0.0
    change_percent: float = 0.0
    pe: float = 0.0
    pb: float = 0.0
    roe: float = 0.0
    volume: float = 0.0
    amount: float = 0.0


class Stock(CamelModel):
    code: str
    name: str
    sector: str = ""
    sector_id: str = ""
    board: Board = Board.MAIN
    market_cap: float = 0.0
    is_st: bool = False
    list_date: str = ""
    snapshot: Optional[StockSnapshot] = None


class StockQuote(CamelModel):
    code: str
    name: str
    price: float
    pre_close: float
    open: float
    high: float
    low: float
    change: float
    change_percent: float
    volume: float
    amount: float
    ts: int
    turnover: Optional[float] = None
    market_cap: Optional[float] = None
    circulating_market_cap: Optional[float] = None
    pe: Optional[float] = None
    pb: Optional[float] = None


class KLine(CamelModel):
    code: str
    date: str
    open: float
    close: float
    high: float
    low: float
    volume: float
    amount: float = 0.0


class MinuteData(CamelModel):
    code: str
    time: str
    price: float
    avg: float
    volume: float
    change_percent: float = 0.0


class Finance(CamelModel):
    code: str
    period: str
    pe: float = 0.0
    pb: float = 0.0
    roe: float = 0.0
    revenue_growth: float = 0.0
    net_margin: float = 0.0
    gross_margin: float = 0.0
    total_revenue: float = 0.0
    net_profit: float = 0.0


class MoneyFlow(CamelModel):
    code: str
    date: str
    ts: int
    main_net: float
    super_large_net: float = 0.0
    large_net: float = 0.0
    medium_net: float = 0.0
    small_net: float = 0.0


class GrayMarketData(CamelModel):
    code: str
    name: str
    date: str
    market: str  # 'sh' | 'sz'
    industry: str = ""
    concept: str = ""
    change_percent: float = 0.0
    main_with_gray: float = 0.0
    gray_fund: float = 0.0
    bright_fund: float = 0.0
    gray_activity: float = 0.0
    rank: int = 0
    ts: int = 0
    total_market_cap: float = 0.0
    circulating_market_cap: float = 0.0


class SectorLeader(CamelModel):
    sector_id: str
    rank: int
    code: str
    name: str
    change_percent: float = 0.0
    continuous_limit: int = 0


class SectorSimpleStock(CamelModel):
    code: str
    name: str
    change_percent: float
    price: float


class Sector(CamelModel):
    id: str
    name: str
    type: str  # 'industry' | 'concept'
    change_percent: float = 0.0
    main_net: float = 0.0
    amount: Optional[float] = None
    leader_code: Optional[str] = None
    stock_count: int = 0


class SectorDetail(Sector):
    leaders: List[SectorLeader] = Field(default_factory=list)
    stocks: List[SectorSimpleStock] = Field(default_factory=list)


class SectorStock(CamelModel):
    code: str
    name: str
    price: float
    change_percent: float
    main_net: float
    gray_fund: Optional[float] = None
    bright_fund: Optional[float] = None
    main_with_gray: Optional[float] = None
    gray_activity: Optional[float] = None
    rank: Optional[int] = None
    in_gray_list: bool = False


class IndexQuote(CamelModel):
    code: str
    name: str
    price: float
    change: float
    change_percent: float
    volume: float = 0.0
    amount: float = 0.0
    ts: int = 0


class MarketTemperature(CamelModel):
    limit_up: int = 0
    limit_down: int = 0
    up_count: int = 0
    down_count: int = 0
    flat_count: int = 0
    avg_change_percent: float = 0.0
    sentiment: int = 0
    sentiment_label: Optional[str] = None
    score: int = 0
    ts: int = 0
    total_amount: Optional[float] = None
    prev_total_amount: Optional[float] = None
    amount_change: Optional[float] = None
    amount_change_percent: Optional[float] = None


class StrategyParam(CamelModel):
    momentum_weight: Optional[float] = None
    value_weight: Optional[float] = None
    quality_weight: Optional[float] = None
    growth_weight: Optional[float] = None
    volume_weight: Optional[float] = None
    min_market_cap: Optional[float] = None
    min_volume: Optional[float] = None
    max_pe: Optional[float] = None
    max_pb: Optional[float] = None
    exclude_st: Optional[bool] = None
    exclude_new: Optional[bool] = None
    boards: Optional[List[Board]] = None
    stock_count: Optional[int] = None


class SelectStockRequest(CamelModel):
    mode: str  # 'auto' | 'manual'
    strategy_id: Optional[str] = None
    stock_count: int = 10
    params: StrategyParam = Field(default_factory=StrategyParam)


class Factors(CamelModel):
    momentum: float = 0.0
    value: float = 0.0
    quality: float = 0.0
    growth: float = 0.0
    volume: float = 0.0


class SelectStockItem(CamelModel):
    code: str
    name: str
    score: float
    rank: int
    price: float = 0.0
    change_percent: float = 0.0
    sector: str = ""
    factors: Factors = Field(default_factory=Factors)
    is_leader: Optional[str] = None  # '龙一' | '龙二' | '龙三'


class StrategyInfo(CamelModel):
    id: str
    name: str
    description: str


class SelectStockResponse(CamelModel):
    request_id: str
    strategy: StrategyInfo
    total_count: int
    cost_ms: int
    cache_hit: bool = False
    data_source: str = ""
    stocks: List[SelectStockItem] = Field(default_factory=list)


class BacktestRequest(CamelModel):
    strategy_id: Optional[str] = None
    stock_code: Optional[str] = None
    start_date: str
    end_date: str
    initial_capital: float
    commission_rate: Optional[float] = None
    stamp_tax_rate: Optional[float] = None
    transfer_fee_rate: Optional[float] = None
    slippage: Optional[float] = None
    position_size: float = 0.1
    max_positions: int = 10
    min_commission: Optional[float] = None


class BacktestMetrics(CamelModel):
    total_return: float = 0.0
    annual_return: float = 0.0
    sharpe: float = 0.0
    max_drawdown: float = 0.0
    win_rate: float = 0.0
    profit_loss_ratio: float = 0.0
    turnover: float = 0.0
    total_trades: int = 0


class Trade(CamelModel):
    code: str
    name: str
    open_date: str
    open_price: float
    close_date: str
    close_price: float
    shares: float
    profit: float
    commission: float
    stamp_tax: float
    return_percent: float


class EquityPoint(CamelModel):
    date: str
    value: float
    benchmark: float


class DrawdownPoint(CamelModel):
    date: str
    value: float


class MonthlyReturn(CamelModel):
    month: str
    return_value: float = Field(alias="return")

    model_config = ConfigDict(
        alias_generator=to_camel, populate_by_name=True, extra="allow"
    )


class BacktestResponse(CamelModel):
    request_id: str
    metrics: BacktestMetrics
    equity_curve: List[EquityPoint] = Field(default_factory=list)
    drawdown_curve: List[DrawdownPoint] = Field(default_factory=list)
    monthly_returns: List[MonthlyReturn] = Field(default_factory=list)
    trades: List[Trade] = Field(default_factory=list)


class DataSourceStatus(str, Enum):
    ONLINE = "online"
    WARNING = "warning"
    OFFLINE = "offline"


class DataSourceInfo(CamelModel):
    name: str
    display_name: str
    status: DataSourceStatus = DataSourceStatus.OFFLINE
    priority: int = 0
    latency: int = 0
    rate_limit: str = ""
    apis: List[str] = Field(default_factory=list)
    is_primary: bool = False
    error_rate: Optional[float] = None
    enabled: Optional[bool] = None
    available: Optional[bool] = None
    latency_ms: Optional[int] = None
    last_error: Optional[str] = None


class TradeParams(CamelModel):
    commission_rate: float
    stamp_tax_rate: float
    transfer_fee_rate: float
    slippage: float
    min_commission: float


class LimitUpStock(CamelModel):
    code: str
    name: str
    price: float
    change_percent: float
    limit_up_count: int
    is_one_word: bool
    first_limit_up_time: str
    last_limit_up_time: str
    seal_amount: float
    seal_ratio: float
    break_count: int
    reseal_minutes: int
    open_count: int
    volume: float
    amount: float
    turnover: float
    industry: str
    ts: int


class LimitUpGroup(CamelModel):
    ladder: int
    count: int
    stocks: List[LimitUpStock]


class LimitUpLadderResponse(CamelModel):
    date: str
    total: int
    limit_up_count: int
    max_ladder: int
    groups: List[LimitUpGroup] = Field(default_factory=list)


class LimitUpScoreDetail(CamelModel):
    seal_strength: float
    market_sentiment: float
    ladder_decay: float
    turnover_fit: float


class LimitUpRecommendItem(LimitUpStock):
    probability: float = 0.0
    level: str = "low"  # 'high' | 'medium' | 'low'
    score_detail: LimitUpScoreDetail = Field(default_factory=LimitUpScoreDetail)


class LimitUpRecommendResponse(CamelModel):
    date: str
    market_sentiment: int
    recommend_count: int
    list: List[LimitUpRecommendItem] = Field(default_factory=list)


class AbnormalLevel(str, Enum):
    NORMAL = "normal"
    WARNING = "warning"
    ABNORMAL = "abnormal"
    SEVERE = "severe"


class DeviationPoint(CamelModel):
    date: str
    stock_change: float
    index_change: float
    deviation: float


class AbnormalRecord(CamelModel):
    date: str
    type: str  # 'abnormal' | 'severe' | 'sameDirection'
    description: str
    deviation: float
    direction: str  # 'up' | 'down'


class AbnormalMoveData(CamelModel):
    code: str
    status: AbnormalLevel = AbnormalLevel.NORMAL
    is_st: bool = False
    three_day_deviation: float = 0.0
    three_day_points: List[DeviationPoint] = Field(default_factory=list)
    four_day_same_direction: str = "none"
    four_day_same_direction_count: int = 0
    four_day_deviation: float = 0.0
    ten_day_deviation: float = 0.0
    abnormal_threshold: float = 20.0
    severe_threshold: float = 100.0
    remaining_to_abnormal: float = 0.0
    remaining_to_severe: float = 0.0
    history: List[AbnormalRecord] = Field(default_factory=list)
    index_code: str = ""
    index_name: str = ""
    ts: int = 0


class CacheLevel(str, Enum):
    MEMORY = "memory"
    FILE = "file"
    BOTH = "both"


T = TypeVar("T")


class ApiResponse(CamelModel, Generic[T]):
    success: bool
    data: Optional[T] = None
    error: Optional[str] = None
    cost_ms: Optional[int] = None
    data_source: Optional[str] = None
    cache_hit: Optional[bool] = None


class RequestResult(CamelModel, Generic[T]):
    data: T
    source: str
    cache_hit: bool
    cost_ms: int


class ScoredStock(CamelModel):
    stock: Stock
    score: float
    factors: Factors = Field(default_factory=Factors)


class StrategyDef(CamelModel):
    id: str
    name: str
    description: str
    category: str
    default_params: StrategyParam
