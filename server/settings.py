"""全局交易参数(单例,可热更新) + 存储时间设置"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Optional

from core.types import TradeParams


DEFAULT_TRADE: TradeParams = TradeParams(
    commissionRate=0.000085,
    stampTaxRate=0.0005,
    transferFeeRate=0.00002,
    slippage=0.001,
    minCommission=5,
)

_trade_params: TradeParams = DEFAULT_TRADE.model_copy()


def get_trade_params() -> TradeParams:
    return _trade_params


def set_trade_params(p: TradeParams) -> None:
    global _trade_params
    _trade_params = p
    _save_trade_params()


# —— 交易参数持久化（server/.config/trade.json）——

TRADE_FILE = Path(__file__).resolve().parent / ".config" / "trade.json"


def _load_trade_params() -> None:
    """启动时从配置文件加载交易参数，解析失败/字段缺失时静默回退默认值"""
    global _trade_params
    try:
        if TRADE_FILE.exists():
            data = json.loads(TRADE_FILE.read_text(encoding="utf-8"))
            cur = DEFAULT_TRADE.model_copy()
            _trade_params = TradeParams(
                commissionRate=float(data.get("commissionRate", cur.commission_rate)),
                stampTaxRate=float(data.get("stampTaxRate", cur.stamp_tax_rate)),
                transferFeeRate=float(data.get("transferFeeRate", cur.transfer_fee_rate)),
                slippage=float(data.get("slippage", cur.slippage)),
                minCommission=float(data.get("minCommission", cur.min_commission)),
            )
    except Exception:
        _trade_params = DEFAULT_TRADE.model_copy()


def _save_trade_params() -> None:
    """持久化交易参数：临时文件写入 + os.replace 原子替换，防止写坏"""
    try:
        TRADE_FILE.parent.mkdir(exist_ok=True)
        p = get_trade_params()
        tmp = TRADE_FILE.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(
                {
                    "commissionRate": p.commission_rate,
                    "stampTaxRate": p.stamp_tax_rate,
                    "transferFeeRate": p.transfer_fee_rate,
                    "slippage": p.slippage,
                    "minCommission": p.min_commission,
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        os.replace(tmp, TRADE_FILE)
    except Exception:
        pass


# 启动时加载交易参数配置
_load_trade_params()


# —— 存储时间设置 ——

CONFIG_DIR = Path(__file__).resolve().parent / ".config"
CONFIG_FILE = CONFIG_DIR / "storage.json"
DEFAULT_STORAGE_DAYS = 3
_storage_days: int = DEFAULT_STORAGE_DAYS


def _load_storage_config() -> None:
    """从配置文件加载存储天数"""
    global _storage_days
    try:
        CONFIG_DIR.mkdir(exist_ok=True)
        if CONFIG_FILE.exists():
            raw = CONFIG_FILE.read_text(encoding="utf-8")
            data = json.loads(raw)
            days = data.get("storageDays", DEFAULT_STORAGE_DAYS)
            if isinstance(days, int) and days >= 1:
                _storage_days = days
    except Exception:
        pass


def _save_storage_config() -> None:
    """持久化存储天数到配置文件"""
    try:
        CONFIG_DIR.mkdir(exist_ok=True)
        CONFIG_FILE.write_text(
            json.dumps({"storageDays": _storage_days}, ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass


# 启动时加载配置
_load_storage_config()


def get_storage_days() -> int:
    return _storage_days


def set_storage_days(days: int) -> None:
    global _storage_days
    if isinstance(days, int) and days >= 1:
        _storage_days = days
        _save_storage_config()
