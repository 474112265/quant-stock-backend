"""通用辅助函数"""
from __future__ import annotations

import re
import time
import random
import string
from datetime import datetime, timedelta
from typing import List, Optional

from .types import Board


def format_stock_code(code: str) -> str:
    """6位代码 -> 带前缀代码(sh/sz/bj)"""
    c = re.sub(r'^(sh|sz|bj)', '', code, flags=re.IGNORECASE)
    c = c.zfill(6)
    prefix = get_exchange_prefix(c)
    return f"{prefix}{c}"


def parse_stock_code(code: str) -> str:
    """带前缀代码 -> 6位纯代码"""
    c = re.sub(r'^(sh|sz|bj)', '', code, flags=re.IGNORECASE)
    return c.zfill(6)


def get_exchange_prefix(code: str) -> str:
    """根据代码判断交易所前缀"""
    c = code.zfill(6)
    if c.startswith(('6', '9', '5')):
        return 'sh'
    if c.startswith(('4', '8')):
        return 'bj'
    return 'sz'


def get_board(code: str) -> Board:
    """根据代码判断板块"""
    c = code.zfill(6)
    if c.startswith(('688', '787')):
        return Board.STAR
    if c.startswith(('300', '301')):
        return Board.GEM
    if c.startswith(('002', '003')):
        return Board.SME
    if c.startswith(('4', '8')):
        return Board.BSE
    return Board.MAIN


def price_limit(code: str, is_st: bool = False) -> float:
    """价格涨跌停限制"""
    board = get_board(code)
    if is_st:
        return 0.05
    if board in (Board.GEM, Board.STAR):
        return 0.2
    if board == Board.BSE:
        return 0.3
    return 0.1


def clamp(v: float, min_v: float, max_v: float) -> float:
    if v < min_v:
        return min_v
    if v > max_v:
        return max_v
    return v


def round2(v: float, decimals: int = 2) -> float:
    """保留指定小数位"""
    f = 10 ** decimals
    return round(v * f) / f


def gen_id() -> str:
    """生成请求 ID"""
    ts = base36(int(time.time() * 1000))
    rand = ''.join(random.choices(string.ascii_lowercase + string.digits, k=6))
    return f"{ts}-{rand}"


def base36(n: int) -> str:
    if n == 0:
        return '0'
    sign = ''
    if n < 0:
        sign = '-'
        n = -n
    chars = '0123456789abcdefghijklmnopqrstuvwxyz'
    out = []
    while n > 0:
        out.append(chars[n % 36])
        n //= 36
    return sign + ''.join(reversed(out))


def format_date(d: datetime) -> str:
    return d.strftime("%Y-%m-%d")


def add_days(d: datetime, days: int) -> datetime:
    return d + timedelta(days=days)


def is_weekday(d: datetime) -> bool:
    return d.weekday() < 5


def trading_days_between(start: str, end: str) -> List[str]:
    """生成两个日期间的交易日列表(跳过周末)"""
    s = datetime.fromisoformat(start)
    e = datetime.fromisoformat(end)
    days: List[str] = []
    cur = s
    while cur <= e:
        if is_weekday(cur):
            days.append(format_date(cur))
        cur += timedelta(days=1)
    return days


def recent_trade_dates(n: int = 5) -> List[str]:
    """最近 N 个交易日(YYYYMMDD)"""
    today = datetime.now()
    dates: List[str] = []
    d = today
    while len(dates) < n:
        if is_weekday(d):
            dates.append(d.strftime("%Y%m%d"))
        d -= timedelta(days=1)
    return dates


def is_trading_hours() -> bool:
    """判断当前是否为交易时段"""
    now = datetime.now()
    if not is_weekday(now):
        return False
    t = now.hour * 100 + now.minute
    return (930 <= t <= 1130) or (1300 <= t <= 1500)
