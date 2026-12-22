"""回测引擎 - 等权周度再平衡(真实数据,异步)

预取候选股K线后用 compute_factors_from_data 复用,模拟循环内无API调用。
交易参数:优先用请求中显式传入的值,缺失时回退到全局设置(/api/settings/trade 保存的值)
复刻自 E:\\量化2\\api\\engines\\backtestEngine.ts
"""
from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from core.async_utils import map_limit
from core.helpers import gen_id, round2
from core.types import (
    BacktestMetrics,
    BacktestRequest,
    BacktestResponse,
    DrawdownPoint,
    EquityPoint,
    KLine,
    MonthlyReturn,
    Trade,
)
from datasources.manager import data_source_manager
from engines.factor import compute_factors_from_data, score_stock
from engines.strategies import get_strategy
from settings import get_trade_params


class Position:
    def __init__(self, code: str, name: str, shares: float, open_price: float, open_date: str):
        self.code = code
        self.name = name
        self.shares = shares
        self.open_price = open_price
        self.open_date = open_date


async def run_backtest(req: BacktestRequest) -> BacktestResponse:
    """回测入口"""
    request_id = gen_id()
    if req.stock_code:
        return await _run_single_stock_backtest(req, request_id)
    return await _run_strategy_backtest(req, request_id)


def _empty_result(request_id: str) -> BacktestResponse:
    return BacktestResponse(
        requestId=request_id,
        metrics=BacktestMetrics(
            totalReturn=0, annualReturn=0, sharpe=0, maxDrawdown=0,
            winRate=0, profitLossRatio=0, turnover=0, totalTrades=0,
        ),
        equityCurve=[],
        drawdownCurve=[],
        monthlyReturns=[],
        trades=[],
    )


def _kline_days_to_today(start_date: str) -> int:
    """从 startDate 到今天的天数"""
    try:
        start = datetime.fromisoformat(start_date)
    except ValueError:
        start = datetime.now()
    today = datetime.now()
    return max(0, (today - start).days)


async def _run_single_stock_backtest(req: BacktestRequest, request_id: str) -> BacktestResponse:
    """单股票回测:startDate 全仓买入,endDate 卖出,期间按收盘价估值净值"""
    # 1. 取股票基础信息
    stock_name = req.stock_code or ""
    try:
        list_res = await data_source_manager.get_stock_list()
        for s in list_res.data:
            if s.code == req.stock_code:
                stock_name = s.name
                break
    except Exception:
        pass

    # 2. 预取 K 线(覆盖 startDate 到今天 + 60 天余量)
    days_from_start_to_today = _kline_days_to_today(req.start_date)
    kline_days = max(365, days_from_start_to_today + 60)

    klines: List[KLine] = []
    try:
        kl_res = await data_source_manager.get_kline(req.stock_code, kline_days)
        klines = list(kl_res.data)
    except Exception:
        return _empty_result(request_id)
    if not klines:
        return _empty_result(request_id)

    # 3. 过滤到回测日期范围内
    range_klines = [k for k in klines if req.start_date <= k.date <= req.end_date]
    if len(range_klines) < 2:
        return _empty_result(request_id)

    # 4. 基准(沪深300)
    bench_map: Dict[str, float] = {}
    try:
        bench_res = await data_source_manager.get_kline("000300", kline_days)
        for k in bench_res.data:
            bench_map[k.date] = k.close
    except Exception:
        pass

    # 5. 交易参数(请求显式值优先,否则回退到全局设置)
    saved = get_trade_params()
    commission_rate = req.commission_rate if req.commission_rate is not None else saved.commission_rate
    stamp_tax_rate = req.stamp_tax_rate if req.stamp_tax_rate is not None else saved.stamp_tax_rate
    transfer_fee_rate = req.transfer_fee_rate if req.transfer_fee_rate is not None else saved.transfer_fee_rate
    slippage = req.slippage if req.slippage is not None else saved.slippage
    min_commission = req.min_commission if req.min_commission is not None else saved.min_commission

    # 6. 模拟交易:首日全仓买入,末日全仓卖出
    open_kline = range_klines[0]
    close_kline = range_klines[-1]

    buy_price = open_kline.open * (1 + slippage)
    cash = float(req.initial_capital)
    shares = math.floor(cash / buy_price / 100) * 100
    if shares <= 0:
        return _empty_result(request_id)
    cost = shares * buy_price
    buy_commission = max(cost * commission_rate, min_commission)
    buy_transfer_fee = cost * transfer_fee_rate
    cash -= cost + buy_commission + buy_transfer_fee

    trades: List[Trade] = []
    positions = [Position(req.stock_code, stock_name, shares, round2(buy_price, 2), open_kline.date)]

    # 7. 计算每日净值 - 直接遍历真实K线
    equity_curve: List[EquityPoint] = []
    bench_start = bench_map.get(open_kline.date) or 3000.0
    for k in range_klines:
        market_value = shares * k.close
        equity = round2(cash + market_value, 2)
        bench_price = bench_map.get(k.date) or bench_start
        equity_curve.append(
            EquityPoint(
                date=k.date,
                value=equity,
                benchmark=round2((bench_price / bench_start) * req.initial_capital, 2),
            )
        )

    # 8. 平仓卖出
    sell_price = close_kline.close * (1 - slippage)
    proceeds = shares * sell_price
    sell_commission = max(proceeds * commission_rate, min_commission)
    sell_stamp_tax = proceeds * stamp_tax_rate
    sell_transfer_fee = proceeds * transfer_fee_rate
    final_cash = cash + proceeds - sell_commission - sell_stamp_tax - sell_transfer_fee

    trades.append(
        Trade(
            code=req.stock_code,
            name=stock_name,
            openDate=open_kline.date,
            openPrice=round2(buy_price, 2),
            closeDate=close_kline.date,
            closePrice=round2(sell_price, 2),
            shares=shares,
            profit=round2(final_cash - req.initial_capital, 2),
            commission=round2(buy_commission + sell_commission, 2),
            stampTax=round2(sell_stamp_tax, 2),
            returnPercent=round2(((sell_price - buy_price) / buy_price) * 100, 2),
        )
    )

    metrics = compute_metrics(equity_curve, trades, float(req.initial_capital), len(range_klines))
    drawdown_curve = _compute_drawdown_curve(equity_curve)
    monthly_returns = _compute_monthly_returns(equity_curve)

    return BacktestResponse(
        requestId=request_id,
        metrics=metrics,
        equityCurve=equity_curve,
        drawdownCurve=drawdown_curve,
        monthlyReturns=monthly_returns,
        trades=trades,
    )


async def _run_strategy_backtest(req: BacktestRequest, request_id: str) -> BacktestResponse:
    """策略组合回测:每 5 个交易日等权再平衡"""
    # 1. 候选股票池
    list_res = await data_source_manager.get_stock_list()
    all_stocks = [s for s in list_res.data if not s.is_st]
    strategy = get_strategy(req.strategy_id) or get_strategy("composite")
    if strategy is None:
        return _empty_result(request_id)
    # 用策略选出较多候选池(30 个),便于周度换仓
    candidate_param = strategy.default_params.model_copy(update={"stock_count": 30})
    candidates = await strategy.evaluate(all_stocks, candidate_param)
    candidate_codes = [c.stock.code for c in candidates]
    stock_map = {s.code: s for s in all_stocks}

    # 2. 预取每只候选股票的收盘价序列(并发 8)
    days_from_start_to_today = _kline_days_to_today(req.start_date)
    kline_days = max(365, days_from_start_to_today + 60)

    async def _fetch_klines(code: str) -> Tuple[str, List[KLine]]:
        try:
            kl = await data_source_manager.get_kline(code, kline_days)
            return code, list(kl.data)
        except Exception:
            return code, []

    fetch_results = await map_limit(candidate_codes, 8, _fetch_klines)

    kline_map: Dict[str, Dict[str, float]] = {}
    kline_full_map: Dict[str, List[KLine]] = {}
    for item in fetch_results:
        if item is None:
            continue
        code, klines_list = item
        m = {k.date: k.close for k in klines_list}
        kline_map[code] = m
        kline_full_map[code] = klines_list

    # 3. 基准(沪深300) - 同时作为交易日历来源
    bench_map: Dict[str, float] = {}
    bench_klines: List[KLine] = []
    try:
        bench_res = await data_source_manager.get_kline("000300", kline_days)
        bench_klines = list(bench_res.data)
        for k in bench_klines:
            bench_map[k.date] = k.close
    except Exception:
        pass

    # 4. 构建交易日列表
    trading_days: List[str] = []
    if bench_klines:
        for k in bench_klines:
            if req.start_date <= k.date <= req.end_date:
                trading_days.append(k.date)
    else:
        date_set = set()
        for m in kline_map.values():
            for d in m.keys():
                if req.start_date <= d <= req.end_date:
                    date_set.add(d)
        trading_days = list(date_set)
    trading_days.sort()
    if len(trading_days) < 5:
        return _empty_result(request_id)

    # 5. 交易参数
    saved = get_trade_params()
    commission_rate = req.commission_rate if req.commission_rate is not None else saved.commission_rate
    stamp_tax_rate = req.stamp_tax_rate if req.stamp_tax_rate is not None else saved.stamp_tax_rate
    transfer_fee_rate = req.transfer_fee_rate if req.transfer_fee_rate is not None else saved.transfer_fee_rate
    slippage = req.slippage if req.slippage is not None else saved.slippage
    min_commission = req.min_commission if req.min_commission is not None else saved.min_commission

    cash = float(req.initial_capital)
    positions: List[Position] = []
    trades: List[Trade] = []
    equity_curve: List[EquityPoint] = []
    bench_start = bench_map.get(trading_days[0]) or 3000.0
    rebal_every = 5

    for i, date in enumerate(trading_days):
        # 周度再平衡
        if i % rebal_every == 0:
            # 卖出全部
            unsold: List[Position] = []
            for pos in positions:
                price_map = kline_map.get(pos.code)
                price = price_map.get(date) if price_map else None
                if not price:
                    unsold.append(pos)
                    continue
                proceeds = pos.shares * price
                commission = max(proceeds * commission_rate, min_commission)
                stamp_tax = proceeds * stamp_tax_rate
                transfer_fee = proceeds * transfer_fee_rate
                cash += proceeds - commission - stamp_tax - transfer_fee
                trades.append(
                    Trade(
                        code=pos.code,
                        name=pos.name,
                        openDate=pos.open_date,
                        openPrice=pos.open_price,
                        closeDate=date,
                        closePrice=price,
                        shares=pos.shares,
                        profit=round2(proceeds - pos.shares * pos.open_price - commission - stamp_tax, 2),
                        commission=round2(commission, 2),
                        stampTax=round2(stamp_tax, 2),
                        returnPercent=round2(((price - pos.open_price) / pos.open_price) * 100, 2),
                    )
                )
            positions = unsold

            # 重新选股(按当日因子评分,复用预取的K线)
            scored_items: List[Tuple[str, float]] = []
            for code in candidate_codes:
                stock = stock_map.get(code)
                if not stock:
                    continue
                full_klines = kline_full_map.get(code, [])
                # 截取到当前日期之前的K线
                hist_klines = [
                    {"close": k.close, "volume": k.volume}
                    for k in full_klines
                    if k.date <= date
                ][-30:]
                factors = compute_factors_from_data(stock, stock.snapshot, hist_klines)
                weights = {
                    "momentum": 0.25, "value": 0.20, "quality": 0.25,
                    "growth": 0.15, "volume": 0.15,
                }
                score = score_stock(stock, factors, weights)
                scored_items.append((code, score))

            scored_items.sort(key=lambda x: x[1], reverse=True)
            top_items = scored_items[: req.max_positions]

            # 等权买入
            per_stock = cash / max(req.max_positions, 1)
            for code, _score in top_items:
                price_map = kline_map.get(code)
                price = price_map.get(date) if price_map else None
                if not price:
                    continue
                slipped_price = price * (1 + slippage)
                shares = math.floor(per_stock / slipped_price / 100) * 100
                if shares <= 0:
                    continue
                cost = shares * slipped_price
                commission = max(cost * commission_rate, min_commission)
                transfer_fee = cost * transfer_fee_rate
                cash -= cost + commission + transfer_fee
                stock = stock_map.get(code)
                positions.append(
                    Position(
                        code=code,
                        name=stock.name if stock else code,
                        shares=shares,
                        open_price=round2(slipped_price, 2),
                        open_date=date,
                    )
                )

        # 计算当日净值
        market_value = 0.0
        for pos in positions:
            price_map = kline_map.get(pos.code)
            price = price_map.get(date) if price_map else None
            if price:
                market_value += pos.shares * price
        equity = round2(cash + market_value, 2)
        bench_price = bench_map.get(date) or bench_start
        equity_curve.append(
            EquityPoint(
                date=date,
                value=equity,
                benchmark=round2((bench_price / bench_start) * req.initial_capital, 2),
            )
        )

    metrics = compute_metrics(equity_curve, trades, float(req.initial_capital), len(trading_days))
    drawdown_curve = _compute_drawdown_curve(equity_curve)
    monthly_returns = _compute_monthly_returns(equity_curve)

    return BacktestResponse(
        requestId=request_id,
        metrics=metrics,
        equityCurve=equity_curve,
        drawdownCurve=drawdown_curve,
        monthlyReturns=monthly_returns,
        trades=trades,
    )


def compute_metrics(
    equity_curve: List[EquityPoint],
    trades: List[Trade],
    initial_capital: float,
    total_days: int,
) -> BacktestMetrics:
    """计算回测指标"""
    if not equity_curve:
        return BacktestMetrics(
            totalReturn=0, annualReturn=0, sharpe=0, maxDrawdown=0,
            winRate=0, profitLossRatio=0, turnover=0, totalTrades=0,
        )
    final_value = equity_curve[-1].value
    total_return = (final_value / initial_capital - 1) * 100
    if final_value > 0 and total_days > 0:
        annual_return = (math.pow(final_value / initial_capital, 250 / total_days) - 1) * 100
    else:
        annual_return = 0.0

    daily_returns: List[float] = []
    for i in range(1, len(equity_curve)):
        prev_val = equity_curve[i - 1].value
        if prev_val:
            daily_returns.append(equity_curve[i].value / prev_val - 1)
        else:
            daily_returns.append(0.0)

    mean_ret = sum(daily_returns) / (len(daily_returns) or 1)
    variance = sum((r - mean_ret) ** 2 for r in daily_returns) / (len(daily_returns) or 1)
    std_ret = math.sqrt(variance)
    sharpe = round2((mean_ret / std_ret) * math.sqrt(250), 2) if std_ret > 0 else 0.0

    peak = equity_curve[0].value
    max_dd = 0.0
    for p in equity_curve:
        if p.value > peak:
            peak = p.value
        if peak > 0:
            dd = (p.value - peak) / peak
            if dd < max_dd:
                max_dd = dd
    max_drawdown = round2(max_dd * 100, 2)

    profits = [t for t in trades if t.profit > 0]
    losses = [t for t in trades if t.profit <= 0]
    win_rate = round2((len(profits) / len(trades)) * 100, 2) if trades else 0.0
    avg_win = sum(t.profit for t in profits) / len(profits) if profits else 0.0
    avg_loss = (
        abs(sum(t.profit for t in losses) / len(losses)) if losses else 0.0
    )
    if avg_loss > 0:
        profit_loss_ratio = round2(avg_win / avg_loss, 2)
    elif avg_win > 0:
        profit_loss_ratio = 99.0
    else:
        profit_loss_ratio = 0.0
    turnover = round2((len(trades) / total_days) * 100, 2) if total_days > 0 else 0.0

    return BacktestMetrics(
        totalReturn=round2(total_return, 2),
        annualReturn=round2(annual_return, 2),
        sharpe=sharpe,
        maxDrawdown=max_drawdown,
        winRate=win_rate,
        profitLossRatio=profit_loss_ratio,
        turnover=turnover,
        totalTrades=len(trades),
    )


def _compute_drawdown_curve(equity_curve: List[EquityPoint]) -> List[DrawdownPoint]:
    out: List[DrawdownPoint] = []
    peak = -math.inf
    for p in equity_curve:
        if p.value > peak:
            peak = p.value
        if peak > 0:
            out.append(DrawdownPoint(date=p.date, value=round2(((p.value - peak) / peak) * 100, 2)))
        else:
            out.append(DrawdownPoint(date=p.date, value=0.0))
    return out


def _compute_monthly_returns(equity_curve: List[EquityPoint]) -> List[MonthlyReturn]:
    """月度收益"""
    monthly: Dict[str, Dict[str, float]] = {}
    for p in equity_curve:
        month = p.date[:7]
        if month not in monthly:
            monthly[month] = {"start": p.value, "end": p.value}
        else:
            monthly[month]["end"] = p.value

    out: List[MonthlyReturn] = []
    for month in sorted(monthly.keys()):
        v = monthly[month]
        ret = round2((v["end"] / v["start"] - 1) * 100, 2) if v["start"] else 0.0
        out.append(MonthlyReturn(month=month, **{"return": ret}))
    return out
