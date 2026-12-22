"""系统设置路由 - 交易参数(全局共享单例) + 存储时间设置

复刻自 E:\\量化2\\api\\routes\\settings.ts
"""
from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from core.types import TradeParams
from settings import get_trade_params, set_trade_params, get_storage_days, set_storage_days
from services.storage_cleanup import cleanup_server_data

router = APIRouter()


class TradeUpdateBody(BaseModel):
    commissionRate: float | None = None
    stampTaxRate: float | None = None
    transferFeeRate: float | None = None
    slippage: float | None = None
    minCommission: float | None = None


@router.get("/trade")
async def get_trade():
    return {"success": True, "data": get_trade_params()}


@router.put("/trade")
async def update_trade(body: TradeUpdateBody):
    try:
        current = get_trade_params()
        new_params = TradeParams(
            commissionRate=body.commissionRate if body.commissionRate is not None else current.commission_rate,
            stampTaxRate=body.stampTaxRate if body.stampTaxRate is not None else current.stamp_tax_rate,
            transferFeeRate=body.transferFeeRate if body.transferFeeRate is not None else current.transfer_fee_rate,
            slippage=body.slippage if body.slippage is not None else current.slippage,
            minCommission=body.minCommission if body.minCommission is not None else current.min_commission,
        )
        set_trade_params(new_params)
        return {"success": True, "data": new_params}
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}


# —— 存储时间设置 ——

class StorageUpdateBody(BaseModel):
    storageDays: int


@router.get("/storage")
async def get_storage():
    return {"success": True, "data": {"storageDays": get_storage_days()}}


@router.put("/storage")
async def update_storage(body: StorageUpdateBody):
    try:
        if body.storageDays < 1:
            return {"success": False, "error": "存储天数不能小于 1"}
        set_storage_days(body.storageDays)
        # 保存时立即执行一次清理
        cleanup_result = cleanup_server_data(body.storageDays)
        return {
            "success": True,
            "data": {"storageDays": get_storage_days(), "cleanupLog": cleanup_result},
        }
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}


@router.post("/storage/cleanup")
async def trigger_cleanup():
    try:
        days = get_storage_days()
        result = cleanup_server_data(days)
        return {"success": True, "data": result}
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}
