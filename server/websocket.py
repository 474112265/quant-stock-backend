"""WebSocket 实时行情推送服务 - 真实数据

所有数据通过 dataSourceManager 异步获取(无 mock)

频道说明:
  - index:       指数行情(高频 3s 推送)
  - sector:      板块行情(高频 3s 推送,逐个板块消息)
  - temperature: 市场温度(高频 3s 推送)
  - stock:       个股行情(需订阅 codes,高频 3s 推送)
  - limitup:     涨停股池 + 打板建议(低频 15s 推送)
  - graymarket:  暗盘 Top30 + 跟踪股票价格(中频 3s 推送)

复刻自 E:\\量化2\\api\\websocket.ts
"""
from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional, Set

from fastapi import WebSocket
from starlette.websockets import WebSocketDisconnect

from core.helpers import clamp, round2
from core.types import (
    LimitUpGroup,
    LimitUpLadderResponse,
    LimitUpRecommendItem,
    LimitUpRecommendResponse,
    LimitUpScoreDetail,
)
from datasources.manager import data_source_manager
from services.gray_market import gray_market_service

# 频道类型常量
VALID_CHANNELS = {"index", "sector", "stock", "temperature", "limitup", "graymarket"}

# 推送间隔
HIGH_FREQ_MS = 3.0  # 高频(指数/板块/温度/个股)
GRAY_FREQ_MS = 3.0  # 暗盘(与服务端缓存 TTL 对齐)
LIMITUP_FREQ_MS = 15.0  # 涨停股池(计算开销大)


@dataclass
class Subscription:
    channels: List[str]
    codes: List[str] = field(default_factory=list)
    gray_codes: List[str] = field(default_factory=list)
    filter_st: bool = True
    last_seq: int = 0


# 全局状态
_clients: dict = {}  # WebSocket -> Subscription
_global_seq: int = 0
_high_task: Optional[asyncio.Task] = None
_gray_task: Optional[asyncio.Task] = None
_limitup_task: Optional[asyncio.Task] = None
_cached_codes: Optional[List[str]] = None
_cached_codes_ts: float = 0.0


async def _get_cached_codes() -> List[str]:
    """缓存股票列表用于抽取随机代码(避免每次推送都打 stockList 接口)"""
    global _cached_codes, _cached_codes_ts
    if _cached_codes and (time.time() - _cached_codes_ts) < 600:
        return _cached_codes
    try:
        res = await data_source_manager.get_stock_list()
        _cached_codes = [s.code for s in res.data]
        _cached_codes_ts = time.time()
        return _cached_codes
    except Exception:
        return []


def _today_str() -> str:
    d = datetime.now()
    return f"{d.year}{d.month:02d}{d.day:02d}"


def _compute_limit_up_score(s, market_sentiment: float):
    """次日连板概率预测(多维度) - 与 limitup 路由保持一致"""
    seal_strength = clamp(s.seal_amount / s.amount, 0, 1) if s.amount > 0 else 0.5
    ladder_decay = 0.6 + 0.4 * (2.71828 ** (-(((s.limit_up_count - 3.5) ** 2) / 8)))
    if s.turnover < 5:
        turnover_fit = 0.6 + s.turnover / 5 * 0.3
    elif s.turnover <= 15:
        turnover_fit = 0.9 + (1 - abs(s.turnover - 10) / 5) * 0.1
    else:
        turnover_fit = clamp(1 - (s.turnover - 15) / 30, 0.4, 0.9)
    one_word_bonus = 1.20 if s.is_one_word else 1.0
    base_rate = 0.42
    seal_w = 0.7 + seal_strength * 0.3
    sentiment_w = 0.75 + market_sentiment * 0.25
    turnover_w = 0.7 + turnover_fit * 0.3
    probability = clamp(
        base_rate * seal_w * sentiment_w * ladder_decay * turnover_w * one_word_bonus * 100,
        5,
        95,
    )
    level = "high" if probability >= 60 else "medium" if probability >= 35 else "low"
    return (
        round2(probability, 1),
        level,
        LimitUpScoreDetail(
            sealStrength=round2(seal_strength, 3),
            marketSentiment=round2(market_sentiment, 3),
            ladderDecay=round2(ladder_decay, 3),
            turnoverFit=round2(turnover_fit, 3),
        ),
    )


async def _send_high_freq_updates(ws: WebSocket) -> None:
    """向单个客户端推送高频更新(指数/板块/温度/个股)"""
    sub = _clients.get(ws)
    if not sub:
        return

    # 指数行情
    if "index" in sub.channels:
        try:
            res = await data_source_manager.get_index_quotes()
            for idx in res.data:
                await ws.send_text(json.dumps({"type": "index", "data": idx.model_dump(by_alias=True)}, ensure_ascii=False, default=str))
        except Exception:
            pass

    # 个股行情
    if "stock" in sub.channels and sub.codes:
        import asyncio as _a

        async def _fetch(code: str):
            try:
                return await data_source_manager.get_quote(code)
            except Exception:
                return None

        results = await _a.gather(
            *[_fetch(c) for c in sub.codes], return_exceptions=True
        )
        for r in results:
            if r and not isinstance(r, Exception) and r.data:
                q = r.data
                await ws.send_text(
                    json.dumps(
                        {
                            "type": "stock",
                            "data": {
                                "code": q.code, "name": q.name, "price": q.price,
                                "preClose": q.pre_close, "open": q.open,
                                "high": q.high, "low": q.low,
                                "change": q.change, "changePercent": q.change_percent,
                                "volume": q.volume, "amount": q.amount,
                                "turnover": q.turnover, "marketCap": q.market_cap,
                                "circulatingMarketCap": q.circulating_market_cap,
                                "pe": q.pe, "pb": q.pb, "ts": q.ts,
                            },
                        },
                        ensure_ascii=False,
                    )
                )

    # 板块行情
    if "sector" in sub.channels:
        try:
            res = await data_source_manager.get_sector_list()
            for sec in res.data:
                await ws.send_text(
                    json.dumps({"type": "sector", "data": sec.model_dump(by_alias=True)}, ensure_ascii=False, default=str)
                )
        except Exception:
            pass

    # 市场温度
    if "temperature" in sub.channels:
        try:
            res = await data_source_manager.get_market_temperature()
            await ws.send_text(
                json.dumps({"type": "temperature", "data": res.data.model_dump(by_alias=True)}, ensure_ascii=False, default=str)
            )
        except Exception:
            pass


async def _send_limit_up_updates(ws: WebSocket) -> None:
    """向单个客户端推送涨停股池 + 打板建议(低频)"""
    sub = _clients.get(ws)
    if not sub or "limitup" not in sub.channels:
        return

    filter_st = sub.filter_st
    date = _today_str()

    import asyncio

    pool_task = asyncio.ensure_future(data_source_manager.get_limit_up_pool())
    temp_task = asyncio.ensure_future(
        data_source_manager.get_market_temperature()
    )
    results = await asyncio.gather(pool_task, temp_task, return_exceptions=True)
    pool_res = results[0]
    temp_res = results[1] if not isinstance(results[1], Exception) else None
    if isinstance(pool_res, Exception) or pool_res is None:
        return

    stocks = pool_res.data
    if filter_st:
        stocks = [s for s in stocks if "ST" not in s.name]

    # 按连板数分组
    group_map: dict = defaultdict(list)
    for s in stocks:
        group_map[s.limit_up_count].append(s)
    groups = [
        LimitUpGroup(ladder=ladder, count=len(lst), stocks=lst)
        for ladder, lst in sorted(group_map.items(), key=lambda x: x[0], reverse=True)
    ]
    max_ladder = groups[0].ladder if groups else 0

    ladder_data = LimitUpLadderResponse(
        date=date,
        total=len(stocks),
        limitUpCount=len(stocks),
        maxLadder=max_ladder,
        groups=groups,
    )
    await ws.send_text(
        json.dumps(
            {"type": "limitup:ladder", "data": ladder_data.model_dump(by_alias=True)},
            ensure_ascii=False,
            default=str,
        )
    )

    # 推送打板建议
    sentiment = (temp_res.data.sentiment if temp_res and temp_res.data else 50)
    market_sentiment = clamp(sentiment / 100, 0, 1)
    items: List[LimitUpRecommendItem] = []
    for s in stocks:
        probability, level, detail = _compute_limit_up_score(s, market_sentiment)
        items.append(
            LimitUpRecommendItem(
                **s.model_dump(by_alias=True),
                probability=probability,
                level=level,
                scoreDetail=detail,
            )
        )
    items.sort(key=lambda x: (-x.probability, -x.seal_amount))
    top = items[:20]

    recommend_data = LimitUpRecommendResponse(
        date=date,
        marketSentiment=round(market_sentiment * 100),
        recommendCount=len(top),
        list=top,
    )
    await ws.send_text(
        json.dumps(
            {"type": "limitup:recommend", "data": recommend_data.model_dump(by_alias=True)},
            ensure_ascii=False,
            default=str,
        )
    )


async def _send_gray_market_updates(ws: WebSocket) -> None:
    """向单个客户端推送暗盘数据(中等频率)"""
    global _global_seq
    sub = _clients.get(ws)
    if not sub or "graymarket" not in sub.channels:
        return

    # 1. 推送暗盘 Top30 榜单(直接走 SWR 缓存,数据龄 ≤3s 与缓存 TTL 一致,
    #    避免每 3s 强制触发后台全量抓取)
    try:
        _global_seq += 1
        seq = _global_seq
        lst = await gray_market_service.get_top_list(30)
        await ws.send_text(
            json.dumps(
                {
                    "type": "graymarket:list",
                    "data": [x.model_dump(by_alias=True) for x in lst],
                    "seq": seq,
                },
                ensure_ascii=False,
                default=str,
            )
        )
        sub.last_seq = seq
    except Exception:
        pass

    # 2. 推送追踪股票的实时价格
    if sub.gray_codes:
        import asyncio

        async def _fetch(code: str):
            try:
                return await data_source_manager.get_quote(code)
            except Exception:
                return None

        results = await asyncio.gather(
            *[_fetch(c) for c in sub.gray_codes], return_exceptions=True
        )
        prices = []
        for r in results:
            if r and not isinstance(r, Exception) and r.data:
                q = r.data
                prices.append(
                    {
                        "code": q.code,
                        "name": q.name,
                        "price": q.price,
                        "changePercent": q.change_percent,
                        "ts": q.ts,
                    }
                )
        if prices:
            await ws.send_text(
                json.dumps(
                    {"type": "graymarket:prices", "data": prices},
                    ensure_ascii=False,
                )
            )


async def _handle_catchup(ws: WebSocket, last_seq: int) -> None:
    """处理客户端重连后的 catchup 回补请求

    回补最近 3 条数据(覆盖约 9 秒的断线窗口)
    """
    try:
        lst = await gray_market_service.get_top_list(30)
        current_seq = gray_market_service.get_last_seq()
        entry = {
            "seq": current_seq,
            "ts": int(time.time() * 1000),
            "list": [x.model_dump(by_alias=True) for x in lst],
        }
        await ws.send_text(
            json.dumps(
                {
                    "type": "graymarket:catchup",
                    "data": {
                        "entries": [entry],
                        "fromSeq": last_seq,
                        "toSeq": current_seq,
                    },
                },
                ensure_ascii=False,
                default=str,
            )
        )
        sub = _clients.get(ws)
        if sub:
            sub.last_seq = current_seq
    except Exception:
        pass


async def _high_freq_loop():
    """高频推送定时器"""
    while True:
        try:
            for ws in list(_clients.keys()):
                try:
                    if ws.client_state.name == "CONNECTED":
                        await _send_high_freq_updates(ws)
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(HIGH_FREQ_MS)


async def _gray_market_loop():
    """暗盘推送定时器"""
    while True:
        try:
            for ws in list(_clients.keys()):
                try:
                    if ws.client_state.name == "CONNECTED":
                        await _send_gray_market_updates(ws)
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(GRAY_FREQ_MS)


async def _limit_up_loop():
    """涨停股池推送定时器"""
    while True:
        try:
            for ws in list(_clients.keys()):
                try:
                    if ws.client_state.name == "CONNECTED":
                        await _send_limit_up_updates(ws)
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(LIMITUP_FREQ_MS)


def _start_tickers() -> None:
    """启动定时推送任务(按频道频率分组)"""
    global _high_task, _gray_task, _limitup_task
    if _high_task is None or _high_task.done():
        _high_task = asyncio.ensure_future(_high_freq_loop())
    if _gray_task is None or _gray_task.done():
        _gray_task = asyncio.ensure_future(_gray_market_loop())
    if _limitup_task is None or _limitup_task.done():
        _limitup_task = asyncio.ensure_future(_limit_up_loop())


def _stop_tickers() -> None:
    """关闭 WebSocket 服务(测试用)"""
    global _high_task, _gray_task, _limitup_task, _cached_codes
    if _high_task and not _high_task.done():
        _high_task.cancel()
    if _gray_task and not _gray_task.done():
        _gray_task.cancel()
    if _limitup_task and not _limitup_task.done():
        _limitup_task.cancel()
    _high_task = None
    _gray_task = None
    _limitup_task = None
    _cached_codes = None
    _clients.clear()


async def websocket_endpoint(ws: WebSocket):
    """WebSocket 连接处理入口"""
    await ws.accept()
    # 默认订阅指数 + 温度(轻量级)
    sub = Subscription(channels=["index", "temperature"])
    _clients[ws] = sub

    try:
        # 首次连接立即推送一次
        try:
            await _send_high_freq_updates(ws)
        except Exception:
            pass

        # 启动定时器(如果尚未启动)
        _start_tickers()

        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
                msg_type = msg.get("type")
                if msg_type == "subscribe":
                    existing = _clients.get(ws)
                    channels = [
                        c for c in msg.get("channels", []) if c in VALID_CHANNELS
                    ]
                    new_sub = Subscription(
                        channels=channels,
                        codes=msg.get("codes", []) or [],
                        gray_codes=msg.get("grayCodes") or msg.get("codes", []) or [],
                        filter_st=msg.get("filterST", True),
                        last_seq=existing.last_seq if existing else 0,
                    )
                    _clients[ws] = new_sub
                    await ws.send_text(
                        json.dumps(
                            {
                                "type": "ack",
                                "data": {
                                    "subscribed": new_sub.channels,
                                    "codes": new_sub.codes,
                                    "grayCodes": new_sub.gray_codes,
                                },
                            },
                            ensure_ascii=False,
                        )
                    )
                elif msg_type == "ping":
                    await ws.send_text(json.dumps({"type": "pong"}))
                elif msg_type == "catchup":
                    last_seq = msg.get("lastSeq") or 0
                    try:
                        await _handle_catchup(ws, last_seq)
                    except Exception:
                        pass
            except Exception:
                # 忽略非法消息
                pass
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        _clients.pop(ws, None)


def setup_websocket_server(app):
    """在 FastAPI 应用上注册 WebSocket 路由"""
    # 注意:不要使用 `from __future__ import annotations` 中的别名,
    # 因为 FastAPI 装饰器需要直接解析函数签名中的类型注解
    from fastapi import WebSocket

    @app.websocket("/ws/realtime")
    async def _ws_endpoint(ws: WebSocket):
        await websocket_endpoint(ws)

    return app
