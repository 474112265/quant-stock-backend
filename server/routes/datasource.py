"""数据源管理路由

复刻自 E:\\量化2\\api\\routes\\datasource.ts
"""
from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from datasources.hybrid import HybridDataSource
from datasources.manager import data_source_manager

router = APIRouter()


class PriorityItem(BaseModel):
    name: str
    priority: float


class PriorityBody(BaseModel):
    sources: list[PriorityItem] | None = None


class SwitchBody(BaseModel):
    name: str | None = None


@router.get("/list")
async def get_list():
    return {"success": True, "data": data_source_manager.get_info()}


@router.put("/priority")
async def update_priority(body: PriorityBody | list[PriorityItem] | None):
    try:
        # 兼容数组直传与 {sources: []} 两种格式
        if isinstance(body, list):
            items = body
        elif body and body.sources is not None:
            items = body.sources
        else:
            items = None
        if items is None:
            return {
                "success": False,
                "error": "期望 [{name, priority}] 或 { sources: [{name, priority}] }",
            }
        for s in items:
            if s.name and s.priority is not None:
                data_source_manager.set_priority(s.name, int(s.priority))
        return {"success": True, "data": data_source_manager.get_info()}
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}


@router.post("/switch")
async def switch_source(body: SwitchBody):
    try:
        if not body.name:
            return {"success": False, "error": "期望 { name }"}
        ok = data_source_manager.switch_primary(body.name)
        if not ok:
            return {"success": False, "error": f"数据源 {body.name} 不存在"}
        return {"success": True, "data": data_source_manager.get_info()}
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}


@router.get("/health")
async def health_check():
    try:
        data = await data_source_manager.health_check_all()
        # 长效预防:暴露 hybrid 单源依赖接口列表
        single_source_warnings: list[str] = []
        hybrid = data_source_manager.get_source("hybrid")
        if isinstance(hybrid, HybridDataSource):
            single_source_warnings = hybrid.get_single_source_interfaces()
        return {
            "success": True,
            "data": data,
            "singleSourceWarnings": single_source_warnings,
        }
    except Exception as e:
        return {"success": False, "error": str(e) or e.__class__.__name__}
