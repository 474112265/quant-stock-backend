"""板块相关路由

复刻自 E:\\量化2\\api\\routes\\sector.ts
"""
from __future__ import annotations

import time

from fastapi import APIRouter, Query

from datasources.manager import data_source_manager

router = APIRouter()


@router.get("/list")
async def get_sector_list(type: str = Query(default=None)):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_sector_list()
        data = result.data
        if type:
            data = [s for s in data if s.type == type]
        return {
            "success": True,
            "data": data,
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


@router.get("/detail/{sector_id}")
async def get_sector_detail(sector_id: str):
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_sector_detail(sector_id)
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


@router.get("/moneyflow")
async def get_sector_moneyflow():
    start = time.perf_counter()
    try:
        result = await data_source_manager.get_sector_money_flow()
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
