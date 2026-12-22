"""策略与选股路由 - 真实数据

复刻自 E:\\量化2\\api\\routes\\strategy.ts
"""
from __future__ import annotations

import time
from typing import List, Optional

from fastapi import APIRouter
from pydantic import BaseModel

from core.helpers import gen_id
from core.types import Board, SelectStockItem, SelectStockResponse, StrategyInfo, StrategyParam
from datasources.manager import data_source_manager
from engines.strategies import STRATEGIES, auto_match_strategy, get_strategy

router = APIRouter()


@router.get("/list")
async def list_strategies():
    return {
        "success": True,
        "data": [
            {
                "id": s.id,
                "name": s.name,
                "description": s.description,
                "category": s.category,
                "defaultParams": s.default_params,
            }
            for s in STRATEGIES
        ],
    }


def _find_sector_leader(stocks, sector_name: str, code: str) -> int:
    """板块龙头判定(同步,基于列表接口附带的行情快照)

    在同 sector 内按当日涨幅排名,前3定为龙一/龙二/龙三
    """
    same = [
        s for s in stocks
        if s.sector == sector_name and s.snapshot is not None
    ]
    same.sort(key=lambda x: x.snapshot.change_percent, reverse=True)
    for idx, s in enumerate(same):
        if s.code == code:
            if idx < 3:
                return idx + 1
            return 0
    return 0


class SelectStockReqBody(BaseModel):
    mode: str = "manual"  # 'auto' | 'manual'
    strategyId: Optional[str] = None
    stockCount: int = 10
    params: Optional[StrategyParam] = None


@router.post("/select")
async def select_stocks(body: SelectStockReqBody):
    start = time.perf_counter()
    try:
        stock_count = body.stockCount or 10
        params = body.params or StrategyParam()

        # 选定策略
        if body.mode == "auto":
            temp = await data_source_manager.get_market_temperature()
            strategy = auto_match_strategy(temp.data)
        else:
            strategy = get_strategy(body.strategyId or "composite") or STRATEGIES[0]

        # 候选股票池
        list_result = await data_source_manager.get_stock_list()
        stocks = list_result.data
        # 合并默认参数与请求参数
        merged_params = strategy.default_params.model_copy(
            update=params.model_dump(exclude_none=True)
        )
        merged_params = merged_params.model_copy(update={"stock_count": stock_count})
        scored = await strategy.evaluate(stocks, merged_params)

        # 构建返回项
        items: List[SelectStockItem] = []
        for i, s in enumerate(scored):
            snap = s.stock.snapshot
            leader_rank = _find_sector_leader(stocks, s.stock.sector, s.stock.code)
            is_leader = "龙一" if leader_rank == 1 else "龙二" if leader_rank == 2 else "龙三" if leader_rank == 3 else None
            items.append(
                SelectStockItem(
                    code=s.stock.code,
                    name=s.stock.name,
                    score=s.score,
                    rank=i + 1,
                    price=snap.price if snap else 0.0,
                    changePercent=snap.change_percent if snap else 0.0,
                    sector=s.stock.sector,
                    factors=s.factors,
                    isLeader=is_leader,
                )
            )

        response = SelectStockResponse(
            requestId=gen_id(),
            strategy=StrategyInfo(
                id=strategy.id, name=strategy.name, description=strategy.description
            ),
            totalCount=len(items),
            costMs=round((time.perf_counter() - start) * 1000),
            cacheHit=False,
            dataSource=list_result.source,
            stocks=items,
        )
        return {
            "success": True,
            "data": response,
            "costMs": response.cost_ms,
            "dataSource": list_result.source,
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e) or e.__class__.__name__,
            "costMs": round((time.perf_counter() - start) * 1000),
        }
