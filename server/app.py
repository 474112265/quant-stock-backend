"""量化选股平台 - FastAPI 应用入口

整合所有路由 + WebSocket + 中间件 + startup 事件
复刻自 E:\\量化2\\api\\app.ts
"""
from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

# 路由
from routes.backtest import router as backtest_router
from routes.datasource import router as datasource_router
from routes.limitup import router as limitup_router
from routes.market import router as market_router
from routes.sector import router as sector_router
from routes.settings_route import router as settings_router
from routes.stock import router as stock_router
from routes.strategy import router as strategy_router

# WebSocket
from websocket import setup_websocket_server


_health_task: Optional[asyncio.Task] = None


async def _health_loop() -> None:
    """周期健康检查:每 60 秒对所有数据源执行 health_check_all"""
    while True:
        try:
            from datasources.manager import data_source_manager

            await data_source_manager.health_check_all()
        except Exception:
            pass
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            break


async def _preload_temperature() -> None:
    """延迟数秒后预热市场温度缓存(全市场翻页统计,冷重建约 20s,提前触发避免首次请求超时)"""
    await asyncio.sleep(3)
    try:
        from datasources.manager import data_source_manager

        await data_source_manager.get_market_temperature()
        print("[startup] 市场温度缓存预热完成")
    except Exception as e:
        print(f"[startup] 市场温度预热失败(将由首次请求重建): {e}")


@asynccontextmanager
async def _lifespan(app: FastAPI):
    """应用生命周期:startup + shutdown"""
    # startup:预热暗盘服务
    try:
        from services.gray_market import gray_market_service

        await gray_market_service.preload()
    except Exception:
        pass

    # startup:执行数据存储时间清理
    try:
        from settings import get_storage_days
        from services.storage_cleanup import cleanup_server_data

        days = get_storage_days()
        result = cleanup_server_data(days)
        print(f"[startup] 数据清理完成: 保留{days}天, 删除{result['removedFiles']}/{result['totalCacheFiles']}个缓存文件")
    except Exception as e:
        print(f"[startup] 数据清理失败: {e}")

    # startup:挂载周期健康检查任务
    global _health_task
    _health_task = asyncio.create_task(_health_loop())
    # startup:后台预热市场温度缓存(不阻塞启动)
    asyncio.create_task(_preload_temperature())

    yield

    # shutdown:取消健康检查任务
    if _health_task is not None:
        _health_task.cancel()
        try:
            await _health_task
        except Exception:
            pass
        _health_task = None


app = FastAPI(
    title="量化选股平台 API",
    version="1.0.0",
    lifespan=_lifespan,
)

# —— 中间件 ——
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def _request_logger(request: Request, call_next):
    """请求日志 + 耗时统计"""
    start = time.perf_counter()
    response = await call_next(request)
    cost_ms = round((time.perf_counter() - start) * 1000)
    print(
        f"[{datetime.now().isoformat()}] "
        f"{request.method} {request.url.path} "
        f"{response.status_code} {cost_ms}ms"
    )
    return response


# —— 路由挂载 ——
app.include_router(stock_router, prefix="/api/stock", tags=["stock"])
app.include_router(sector_router, prefix="/api/sector", tags=["sector"])
app.include_router(market_router, prefix="/api/market", tags=["market"])
app.include_router(strategy_router, prefix="/api/strategy", tags=["strategy"])
app.include_router(backtest_router, prefix="/api/backtest", tags=["backtest"])
app.include_router(datasource_router, prefix="/api/datasource", tags=["datasource"])
app.include_router(settings_router, prefix="/api/settings", tags=["settings"])
app.include_router(limitup_router, prefix="/api/limitup", tags=["limitup"])

# —— WebSocket ——
setup_websocket_server(app)


# —— 健康检查 ——
@app.get("/api/health")
async def health():
    return {
        "success": True,
        "message": "ok",
        "time": datetime.now().isoformat(),
    }


# —— 404 ——
@app.exception_handler(404)
async def _not_found_handler(request: Request, exc):
    return JSONResponse(
        status_code=404,
        content={
            "success": False,
            "error": f"API not found: {request.method} {request.url.path}",
        },
    )


# —— 全局错误处理 ——
@app.exception_handler(Exception)
async def _global_exception_handler(request: Request, exc):
    print(f"[ERROR] {exc}")
    return JSONResponse(
        status_code=500,
        content={"success": False, "error": str(exc) or "Server internal error"},
    )
