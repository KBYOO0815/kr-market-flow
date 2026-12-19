"""GET /api/flow 합성 데이터. 실제 시세가 아니다. 키 없이 화면과 API를 확인할 때 쓴다."""

from __future__ import annotations

import math
import random
from datetime import date, datetime, timedelta
from typing import Callable

from .flow import (
    KOSDAQ, KOSPI, Broker, Brokers, DailyBar, IndexNow, IntradayFlow, InvestorDay, MarketInput, StockNow, build,
)

THEMES = ["반도체", "HBM", "2차전지", "로봇", "조선", "방산", "원전", "바이오", "AI 소프트웨어", "전력기기",
          "자동차", "게임", "엔터", "금융지주", "화장품"]
BROKERS = ["가상증권A", "가상증권B", "가상증권C", "가상외국계D", "가상외국계E", "가상증권F", "가상증권G"]


def _trading_days(end: date, n: int) -> list[str]:
    days, d = [], end
    while len(days) < n:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            days.append(d.strftime("%Y%m%d"))
    return days[::-1]


def market_input(now: datetime, n: int = 100) -> MarketInput:
    rnd = random.Random(20261215)
    open_ = now.replace(hour=9, minute=0, second=0, microsecond=0)
    progress = min(max((now - open_).total_seconds() / 23400, 0.02), 1.0)  # 장중 진행률
    minute = (now - open_).total_seconds() / 60
    days = _trading_days(now.date(), 60)
    stocks, themes, intraday, brokers, daily, investors = [], {}, {}, {}, {}, {}
    for i in range(n):
        code = f"S{i + 1:05d}"
        market = KOSPI if i % 3 else KOSDAQ
        k = rnd.sample(range(len(THEMES)), rnd.choice([1, 1, 2, 3]))
        themes[code] = [THEMES[j] for j in k]
        bias = 0.004 * math.sin(k[0])  # 테마별 60일 추세
        close, bars = rnd.uniform(5000, 200000), []
        for dt in days:
            close *= 1 + bias + rnd.gauss(0, 0.02)
            bars.append(DailyBar(dt, round(close), round(close * 1.02), round(close * 0.98)))
        daily[code] = bars
        change = round(3 * math.sin(k[0] + minute / 90) + rnd.gauss(0, 1.5), 2)
        price = round(bars[-1].close * (1 + change / 100))
        amount_m = (5e5 / (i + 1) ** 0.8) * progress * (1 + 0.3 * math.sin(k[0] + minute / 60))
        stocks.append(StockNow(code, f"가상종목{i + 1:03d}", market, 0, price, change, amount_m))
        f = amount_m * 0.08 * math.sin(k[0] * 1.7 + minute / 120)
        inst = amount_m * 0.05 * math.cos(k[0] + minute / 150)
        intraday[code] = IntradayFlow(round(f, 1), round(inst, 1), round(-0.1 * f, 1), round(0.6 * f + 0.4 * inst, 1))
        names = rnd.sample(BROKERS, 6)
        brokers[code] = Brokers(
            [Broker(nm, rnd.randint(1, 50) * 1000) for nm in names[:3]],
            [Broker(nm, rnd.randint(1, 50) * 1000) for nm in names[3:]],
            abs(f) * 1e6 / price + 5000, max(0.0, -f) * 1e6 / price + 5000,
        )
        investors[code] = [InvestorDay(dt, -(fv + iv), fv, iv) for dt in days
                           for fv, iv in [(rnd.gauss(bias * 2e5, 3e3), rnd.gauss(-bias * 1e5, 2e3))]]
    stocks.sort(key=lambda s: -s.amount_m)
    stocks = [StockNow(s.code, s.name, s.market, r + 1, s.price, s.change, s.amount_m) for r, s in enumerate(stocks)]
    kospi = [2500 * (1 + 0.001 * j) for j in range(60)]
    kosdaq = [800 * (1 - 0.0005 * j) for j in range(60)]
    return MarketInput(
        now, stocks, themes, intraday, brokers, daily, investors,
        {KOSPI: IndexNow(kospi[-1] * 1.004, 0.4), KOSDAQ: IndexNow(kosdaq[-1] * 0.997, -0.3)},
        {KOSPI: kospi, KOSDAQ: kosdaq},
    )


class SyntheticFlow:
    def __init__(self, clock: Callable[[], datetime]):
        self.clock = clock

    def snapshot(self) -> dict:
        now = self.clock()
        body = build(market_input(now))
        body["generatedAt"] = now.isoformat(timespec="seconds")
        body["session"] = "open"
        body["fundFilter"] = "list"
        body["sources"] = {"synthetic": now.isoformat(timespec="seconds")}
        body["failures"] = {}
        return body
