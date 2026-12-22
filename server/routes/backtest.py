"""回测路由

复刻自 E:\\量化2\\api\\routes\\backtest.ts
"""
from __future__ import annotations

import time

from fastapi import APIRouter
from pydantic import BaseModel

from core.types import BacktestRequest
from engines.backtest import run_backtest

router = APIRouter()

# 注意:交易参数(commissionRate/stampTaxRate/transferFeeRate/slippage/minCommission)
# 不在此处提供默认值 - 由 backtestEngine 在请求未显式传入时回退到 /api/settings/trade 保存的全局设置。
DEFAULT_REQ = {
    "initialCapital": 1000000,
    "positionSize": 0.1,
    "maxPositions": 10,
}


class BacktestBody(BaseModel):
    strategyId: str | None = None
    stockCode: str | None = None
    startDate: str | None = None
    endDate: str | None = None
    initialCapital: float | None = None
    commissionRate: float | None = None
    stampTaxRate: float | None = None
    transferFeeRate: float | None = None
    slippage: float | None = None
    positionSize: float | None = None
    maxPositions: int | None = None
    minCommission: float | None = None


@router.post("/run")
async def run(body: BacktestBody):
    start = time.perf_counter()
    try:
        merged = {**DEFAULT_REQ, **body.model_dump(exclude_none=True)}
        # 简单校验
        if not merged.get("startDate") or not merged.get("endDate"):
            return {
                "success": False,
                "error": "startDate / endDate 必填",
                "costMs": round((time.perf_counter() - start) * 1000),
            }
        if not merged.get("strategyId") and not merged.get("stockCode"):
            return {
                "success": False,
                "error": "请选择策略或输入股票代码",
                "costMs": round((time.perf_counter() - start) * 1000),
            }
        req = BacktestRequest(
            strategyId=merged.get("strategyId"),
            stockCode=merged.get("stockCode"),
            startDate=merged["startDate"],
            endDate=merged["endDate"],
            initialCapital=float(merged["initialCapital"]),
            commissionRate=merged.get("commissionRate"),
            stampTaxRate=merged.get("stampTaxRate"),
            transferFeeRate=merged.get("transferFeeRate"),
            slippage=merged.get("slippage"),
            positionSize=float(merged.get("positionSize", 0.1)),
            maxPositions=int(merged.get("maxPositions", 10)),
            minCommission=merged.get("minCommission"),
        )
        result = await run_backtest(req)
        return {
            "success": True,
            "data": result,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
