"""합성 데이터 원천. 키 없이 로컬에서 화면과 API를 확인할 때 쓴다. 실제 시세가 아니다."""

from __future__ import annotations

import asyncio
import math
from datetime import datetime, timedelta

from .aggregator import KST, FlowAggregator

THEMES = {
    "반도체": ["S00001", "S00002", "S00003"],
    "로봇": ["S00004", "S00005"],
    "이차전지": ["S00006", "S00007", "S00008"],
    "조선": ["S00009", "S00010"],
    "바이오": ["S00011", "S00012"],
    "전력기기": ["S00013", "S00014", "S00001"],
}
STEP = timedelta(seconds=10)


class SyntheticClock:
    """실제 시각과 무관하게 거래일 10:30부터 실제 속도로 흐르는 가상 시계."""

    def __init__(self, start: datetime | None = None):
        self.start = start or datetime(2026, 12, 15, 10, 30, tzinfo=KST)
        self._real0 = datetime.now(KST)

    def __call__(self) -> datetime:
        return self.start + (datetime.now(KST) - self._real0)


def _rate(code: str, minute: float) -> float:
    """분당 거래대금(원)."""
    k = int(code[1:])
    return 2e8 * (1 + k % 4) * (1.2 + math.sin(k + minute / 17)) + 5e7 * k


class SyntheticFeed:
    def __init__(self, clock: SyntheticClock):
        self.clock = clock
        self.opened = clock.start.replace(hour=9, minute=0, second=0, microsecond=0)
        self.agg = FlowAggregator(THEMES, self.opened.date())
        self.agg.feed_up(self.opened)
        self.cum = {c: 0.0 for c in self.agg.codes}
        for code in self.agg.codes:
            self.agg.observe(code, self.opened, 0.0)
        self.t = self.opened
        self.advance(clock())

    def advance(self, to: datetime) -> None:
        """10초 간격 체결을 to 시각까지 채운다."""
        while self.t + STEP <= to:
            self.t += STEP
            minute = (self.t - self.opened).total_seconds() / 60
            for code in self.cum:
                self.cum[code] += _rate(code, minute) / 6
                change = round(3 * math.sin(int(code[1:]) + minute / 40), 2)
                self.agg.observe(code, self.t, self.cum[code], change)

    async def run(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), 10)
            except asyncio.TimeoutError:
                pass
            self.advance(self.clock())
