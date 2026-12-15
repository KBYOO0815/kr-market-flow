"""테마별 5분 거래대금 집계.

체결 한 건의 거래대금을 더하지 않고, 종목별 '누적거래대금'의 증가분을 5분 구간에 나눠 담는다.
누적값은 단조 증가하므로 같은 체결이 두 번 오거나(중복), 재접속 뒤 다시 오거나, 순서가 바뀌어도
증가분이 0 또는 음수가 되어 무시된다. 따라서 중복 집계가 생기지 않는다.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone

KST = timezone(timedelta(hours=9))
OPEN = time(9, 0)
BUCKET_MIN = 5
LAST_BUCKET = 77  # 15:25~15:30 구간. 15:30 단일가 체결도 여기에 넣는다.
WINDOW = 12  # API가 돌려주는 연속 5분 구간 수


class NotReady(Exception):
    """아직 12개 연속 완료 구간이 확보되지 않았다."""


def bucket_index(ts: datetime) -> int:
    """09:00 기준 5분 구간 번호. 장 시작 전은 음수, 15:30 이후는 마지막 구간."""
    ts = ts.astimezone(KST)
    opened = datetime.combine(ts.date(), OPEN, KST)
    minutes = (ts - opened).total_seconds() / 60
    if minutes < 0:
        return -1
    return min(int(minutes // BUCKET_MIN), LAST_BUCKET)


def bucket_start(day: date, index: int) -> datetime:
    return datetime.combine(day, OPEN, KST) + timedelta(minutes=BUCKET_MIN * index)


def close_cutoff(day: date) -> datetime:
    """정규장 종가 단일가(15:30) 체결까지만 집계한다. 이후 시간외 체결은 기준점만 갱신한다."""
    return datetime.combine(day, time(15, 31), KST)


@dataclass
class _Stock:
    cum: float | None = None  # 지금까지 본 가장 큰 누적거래대금(원)
    change: float | None = None  # 최근 등락률(%)
    buckets: dict[int, float] = field(default_factory=dict)  # 구간 번호 -> 거래대금(원)


class FlowAggregator:
    def __init__(self, themes: dict[str, list[str]], started_at: datetime, unit_won: float = 1.0):
        if not themes:
            raise ValueError("테마가 없습니다")
        self.themes = {name: list(dict.fromkeys(codes)) for name, codes in themes.items()}
        self.unit_won = unit_won
        self._lock = threading.Lock()
        self._reset(started_at)

    def _reset(self, started_at: datetime) -> None:
        started_at = started_at.astimezone(KST)
        self.day = started_at.date()
        # 수집 시작 시각 이후에 '처음부터' 지켜본 구간만 완전한 구간으로 본다.
        idx = bucket_index(started_at)
        if idx < 0:
            self.first_full = 0
        elif started_at == bucket_start(self.day, idx):
            self.first_full = idx
        else:
            self.first_full = idx + 1
        self.stocks: dict[str, _Stock] = {
            code: _Stock() for codes in self.themes.values() for code in codes
        }

    @property
    def codes(self) -> list[str]:
        return list(self.stocks)

    def seed_change(self, code: str, change: float) -> None:
        """REST 조회(ka90002)로 받은 등락률을 초깃값으로 넣는다."""
        with self._lock:
            if code in self.stocks and self.stocks[code].change is None:
                self.stocks[code].change = change

    def observe(self, code: str, ts: datetime, cum_amount: float, change: float | None = None) -> None:
        """체결 한 건. cum_amount는 그 종목의 당일 누적거래대금(API 단위)."""
        ts = ts.astimezone(KST)
        with self._lock:
            if ts.date() != self.day:
                if ts.date() < self.day:
                    return
                self._reset(datetime.combine(ts.date(), time(0, 0), KST))
            stock = self.stocks.get(code)
            if stock is None:
                return
            if change is not None:
                stock.change = change
            cum = cum_amount * self.unit_won
            if stock.cum is None:
                # 첫 관측은 기준점으로만 쓴다. 이전 체결이 어느 구간인지 알 수 없기 때문이다.
                stock.cum = cum
                return
            delta = cum - stock.cum
            if delta <= 0:
                return  # 중복·재전송·역순 체결
            stock.cum = cum
            idx = bucket_index(ts)
            if idx >= 0 and ts < close_cutoff(self.day):
                stock.buckets[idx] = stock.buckets.get(idx, 0.0) + delta

    def snapshot(self, now: datetime) -> dict:
        """README의 GET /api/themes 응답. 12개 연속 완료 구간이 없으면 NotReady."""
        now = now.astimezone(KST)
        with self._lock:
            if now.date() != self.day:
                raise NotReady("오늘 수집된 데이터가 없습니다")
            current = bucket_index(now)
            if current < 0:
                raise NotReady("장 시작 전입니다")
            if now >= bucket_start(self.day, LAST_BUCKET + 1):
                last = LAST_BUCKET
            else:
                last = min(current - 1, LAST_BUCKET)
            first = last - WINDOW + 1
            if first < self.first_full:
                ready_at = bucket_start(self.day, self.first_full + WINDOW).strftime("%H:%M")
                raise NotReady(f"1시간 분량을 모으는 중입니다 ({ready_at} KST부터 제공)")
            themes = []
            for name, codes in self.themes.items():
                stocks = [self.stocks[c] for c in codes]
                amounts = [
                    round(sum(s.buckets.get(i, 0.0) for s in stocks) / 1e8, 1)
                    for i in range(first, last + 1)
                ]
                changes = [s.change for s in stocks if s.change is not None]
                change = round(sum(changes) / len(changes), 2) if changes else 0.0
                themes.append({"name": name, "change": change, "amounts": amounts})
            as_of = bucket_start(self.day, last + 1)
            return {"asOf": as_of.isoformat(), "themes": themes}
