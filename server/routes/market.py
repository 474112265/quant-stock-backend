"""市场行情路由

复刻自 E:\\量化2\\api\\routes\\market.ts
"""
from __future__ import annotations

import time

from fastapi import APIRouter

from datasources.manager import data_source_manager

router = APIRouter()


@router.get("/temperature")
async def get_temperature():
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_market_temperature()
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


@router.get("/index")
async def get_index():
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_index_quotes()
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
