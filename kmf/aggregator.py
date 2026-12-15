"""테마별 5분 거래대금 집계.

체결 한 건의 거래대금을 더하지 않고, 종목별 '누적거래대금'의 증가분을 5분 구간에 나눠 담는다.
누적값은 단조 증가하므로 같은 체결이 두 번 오거나(중복), 재접속 뒤 다시 오거나, 순서가 바뀌어도
증가분이 0 또는 음수가 되어 무시된다. 따라서 중복 집계가 생기지 않는다.

실시간 수신이 정상이던 시간(feed_up ~ feed_down)도 함께 기록한다. 수신이 확인되지 않은 구간은
'거래 없음(0원)'과 구분해 결측으로 보고, 결측이 있는 1시간 창은 응답하지 않는다(NotReady).
재접속 직후 첫 체결은 기준점으로만 써서, 끊긴 동안 쌓인 거래대금이 한 구간에 몰리지 않게 한다.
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


def bucket_end(day: date, index: int) -> datetime:
    """구간이 끝나는 시각. 마지막 구간은 15:30 단일가 체결이 들어오는 15:31까지로 본다."""
    return close_cutoff(day) if index >= LAST_BUCKET else bucket_start(day, index + 1)


def _hm(ts: datetime) -> str:
    return ts.astimezone(KST).strftime("%H:%M")


@dataclass
class _Stock:
    cum: float | None = None  # 지금까지 본 가장 큰 누적거래대금(원)
    rebase: bool = False  # 재접속 뒤 다음 증가분은 버리고 기준점만 옮긴다
    change: float | None = None  # 정규장 최근 체결 기준 등락률(%)
    change_key: tuple[datetime, float] | None = None  # change를 정한 체결의 (시각, 누적거래대금). None이면 REST 초깃값
    buckets: dict[int, float] = field(default_factory=dict)  # 구간 번호 -> 거래대금(원)


class FlowAggregator:
    def __init__(self, themes: dict[str, list[str]], day: date, unit_won: float = 1.0):
        if not themes:
            raise ValueError("테마가 없습니다")
        self.themes = {name: list(dict.fromkeys(codes)) for name, codes in themes.items()}
        self.unit_won = unit_won
        self._lock = threading.Lock()
        self.first_up: datetime | None = None  # 처음 수신을 확인한 시각
        self.up_since: datetime | None = None  # 지금 이어지고 있는 정상 수신의 시작
        self.down_since: datetime | None = None  # 마지막으로 끊긴 시각
        self.intervals: list[tuple[datetime, datetime]] = []  # 끝난 정상 수신 구간
        self._new_day(day)

    def _new_day(self, day: date) -> None:
        self.day = day
        self.stocks: dict[str, _Stock] = {
            code: _Stock() for codes in self.themes.values() for code in codes
        }

    @property
    def codes(self) -> list[str]:
        return list(self.stocks)

    # ---- 수신 상태 ----
    def feed_up(self, ts: datetime) -> None:
        """실시간 등록과 수신이 확인되었다. 이미 정상이면 아무것도 하지 않는다."""
        ts = ts.astimezone(KST)
        with self._lock:
            if self.up_since is not None:
                return
            self.up_since = ts
            if self.first_up is None:
                self.first_up = ts
            for stock in self.stocks.values():
                stock.rebase = stock.cum is not None

    def feed_down(self, ts: datetime) -> None:
        """연결이 끊겼거나 수신이 멈췄다. ts는 마지막으로 정상 수신한 시각."""
        ts = ts.astimezone(KST)
        with self._lock:
            if self.up_since is None:
                return
            self.intervals.append((self.up_since, max(ts, self.up_since)))
            self.up_since = None
            self.down_since = ts

    def _covered(self, start: datetime, end: datetime) -> bool:
        if self.up_since is not None and self.up_since <= start:
            return True
        return any(s <= start and e >= end for s, e in self.intervals)

    def status(self) -> str:
        with self._lock:
            if self.up_since is not None:
                return "수집 중"
            if self.first_up is None:
                return "실시간 등록 확인 대기 중"
            return f"실시간 수신 끊김, 재접속 중 ({_hm(self.down_since)}부터)"

    # ---- 데이터 ----
    def seed_change(self, code: str, change: float, ts: datetime) -> None:
        """REST 조회(ka90002)로 받은 등락률을 초깃값으로 넣는다. 실시간 체결이 오면 덮어쓴다.
        장 시작 전·마감 후 조회값은 정규장 등락률이 아닐 수 있어 쓰지 않는다."""
        ts = ts.astimezone(KST)
        if ts.date() != self.day or bucket_index(ts) < 0 or ts >= close_cutoff(self.day):
            return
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
                self._new_day(ts.date())
            stock = self.stocks.get(code)
            if stock is None:
                return
            regular = ts < close_cutoff(self.day)
            cum = cum_amount * self.unit_won
            # 등락률은 정규장(09:00~15:30 단일가) 체결 중 가장 늦은 것만 반영한다. 장전·시간외 체결과
            # 늦게 도착한 이전 체결은 덮어쓰지 않는다. 같은 초면 누적거래대금이 큰 쪽이 나중 체결이다.
            key = (ts, cum)
            in_session = regular and bucket_index(ts) >= 0
            if change is not None and in_session and (stock.change_key is None or key >= stock.change_key):
                stock.change, stock.change_key = change, key
            if stock.cum is None:
                # 첫 관측은 기준점으로만 쓴다. 이전 체결이 어느 구간인지 알 수 없기 때문이다.
                stock.cum = cum
                return
            delta = cum - stock.cum
            if delta <= 0:
                return  # 중복·재전송·역순 체결
            stock.cum = cum
            if stock.rebase:
                stock.rebase = False  # 끊긴 동안 쌓인 증가분은 어느 구간인지 알 수 없어 버린다
                return
            idx = bucket_index(ts)
            if idx >= 0 and regular:
                stock.buckets[idx] = stock.buckets.get(idx, 0.0) + delta

    def snapshot(self, now: datetime) -> dict:
        """README의 GET /api/themes 응답. 수신이 확인된 연속 12개 완료 구간이 없으면 NotReady."""
        now = now.astimezone(KST)
        with self._lock:
            if now.date() != self.day:
                raise NotReady("오늘 수집된 데이터가 없습니다")
            current = bucket_index(now)
            if current < 0:
                raise NotReady("장 시작 전입니다")
            if now >= close_cutoff(self.day):
                last = LAST_BUCKET
            else:
                last = min(current - 1, LAST_BUCKET - 1)
            first = last - WINDOW + 1
            if first < 0:
                ready = bucket_start(self.day, WINDOW)
                raise NotReady(f"1시간 분량을 모으는 중입니다 ({_hm(ready)} KST부터 제공)")
            missing = [
                b for b in range(first, last + 1)
                if not self._covered(bucket_start(self.day, b), bucket_end(self.day, b))
            ]
            if missing:
                raise NotReady(self._missing_reason(missing[-1]))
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
            as_of = bucket_end(self.day, last) if last < LAST_BUCKET else bucket_start(self.day, last + 1)
            return {"asOf": as_of.isoformat(), "themes": themes}

    def _missing_reason(self, last_missing: int) -> str:
        if self.first_up is None:
            return "실시간 등록 확인을 기다리는 중입니다"
        if self.up_since is None:
            return f"실시간 수신이 끊겨 재접속 중입니다 ({_hm(self.down_since)}부터)"
        ready_idx = last_missing + 1 + WINDOW
        if ready_idx > LAST_BUCKET + 1:
            return "수신이 확인되지 않은 구간이 있어 오늘은 1시간 연속 데이터를 제공할 수 없습니다"
        ready = _hm(bucket_start(self.day, ready_idx))
        if bucket_start(self.day, last_missing) < self.first_up:
            return f"1시간 분량을 모으는 중입니다 ({ready} KST부터 제공)"
        return f"수신이 끊겼던 구간이 있어 {ready} KST부터 다시 제공합니다"


