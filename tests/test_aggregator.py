from datetime import date, datetime

import pytest

from kmf.aggregator import KST, FlowAggregator, NotReady, bucket_index

DAY = date(2026, 12, 15)


def at(h, m, s=0):
    return datetime(2026, 12, 15, h, m, s, tzinfo=KST)


def make(themes, up=(9, 0), unit_won=1.0):
    agg = FlowAggregator(themes, DAY, unit_won)
    if up is not None:
        agg.feed_up(at(*up))
    return agg


def feed_hour(agg, code="A", per_bucket=1e8, buckets=12):
    """09:00부터 구간마다 per_bucket원씩 늘어나는 누적 체결을 넣는다."""
    cum = 0.0
    agg.observe(code, at(9, 0), cum)
    for b in range(buckets):
        minute = 5 * b + 2
        cum += per_bucket
        agg.observe(code, at(9 + minute // 60, minute % 60), cum)
    return cum


def test_bucket_index():
    assert bucket_index(at(8, 59)) == -1
    assert bucket_index(at(9, 0)) == 0
    assert bucket_index(at(9, 4, 59)) == 0
    assert bucket_index(at(9, 5)) == 1
    assert bucket_index(at(15, 30)) == 77


def test_twelve_buckets_in_eok_won():
    agg = make({"반도체": ["A", "B"]})
    feed_hour(agg, "A", per_bucket=1e8)
    feed_hour(agg, "B", per_bucket=2.5e8)
    snap = agg.snapshot(at(10, 0, 1))
    assert snap["asOf"] == "2026-12-15T10:00:00+09:00"
    assert snap["themes"][0]["amounts"] == [3.5] * 12


def test_unit_conversion_million_won():
    agg = make({"T": ["A"]}, unit_won=1_000_000)
    agg.observe("A", at(9, 0), 0)
    for b in range(12):
        agg.observe("A", at(9, 5 * b + 1), 100 * (b + 1))  # 100백만원 = 1억
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"] == [1.0] * 12


def test_duplicate_and_replayed_ticks_not_double_counted():
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 0), 0)
    for b in range(12):
        ts, cum = at(9, 5 * b + 1), 1e8 * (b + 1)
        agg.observe("A", ts, cum)
        agg.observe("A", ts, cum)  # 중복
    for b in range(12):  # 이미 받은 체결이 다시 오는 경우
        agg.observe("A", at(9, 5 * b + 1), 1e8 * (b + 1))
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"] == [1.0] * 12


def test_first_observation_is_baseline_only():
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 3), 50e8)  # 장 초반부터 쌓인 누적값
    agg.observe("A", at(9, 4), 51e8)
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"][0] == 1.0


def test_one_hour_needed_after_feed_starts():
    agg = make({"T": ["A"]}, up=(9, 2))  # 9:02 수신 시작 -> 9:05 구간부터 완전
    feed_hour(agg)
    with pytest.raises(NotReady, match="1시간 분량.*10:05"):
        agg.snapshot(at(10, 0))
    with pytest.raises(NotReady, match="장 시작 전"):
        agg.snapshot(at(8, 50))
    agg.snapshot(at(10, 5))


def test_after_close_returns_last_hour_and_ignores_after_hours():
    agg = make({"T": ["A"]}, up=(8, 0))
    agg.observe("A", at(9, 0), 0)
    agg.observe("A", at(15, 30, 0), 7e8)
    agg.observe("A", at(16, 10), 9e8)  # 시간외
    snap = agg.snapshot(at(17, 0))
    assert snap["asOf"] == "2026-12-15T15:30:00+09:00"
    assert snap["themes"][0]["amounts"][-1] == 7.0


def test_change_is_mean_of_known_constituents():
    agg = make({"T": ["A", "B", "C"]})
    agg.seed_change("A", 1.0, at(9, 0, 30))
    agg.observe("B", at(9, 1), 0, change=-2.0)
    agg.observe("B", at(9, 2), 1, change=4.0)
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 2.5


def test_stock_in_two_themes_counts_in_both():
    agg = make({"X": ["A"], "Y": ["A", "B"]})
    feed_hour(agg, "A")
    snap = {t["name"]: t["amounts"][0] for t in agg.snapshot(at(10, 0))["themes"]}
    assert snap == {"X": 1.0, "Y": 1.0}


def test_unknown_code_and_previous_day_ignored():
    agg = make({"T": ["A"]})
    agg.observe("ZZZ", at(9, 1), 1)
    agg.observe("A", datetime(2026, 12, 14, 15, 0, tzinfo=KST), 1)
    assert agg.stocks["A"].cum is None


# ---- Codex 리뷰 1: 수신 장애를 0원 거래로 보이지 않기 ----

def test_unregistered_feed_is_not_reported_as_zero_trading():
    """09시에 시작했지만 실시간 등록이 확인되지 않은 채 10시가 되면 0원 12개가 아니라 503이어야 한다."""
    agg = make({"T": ["A"]}, up=None)
    with pytest.raises(NotReady, match="실시간 등록 확인"):
        agg.snapshot(at(10, 0))
    assert agg.status() == "실시간 등록 확인 대기 중"


def test_confirmed_feed_with_no_trades_is_zero():
    """수신이 확인된 상태에서 체결이 없으면 정상적인 0원이다."""
    agg = make({"T": ["A"]})
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"] == [0.0] * 12


def test_currently_disconnected_is_503_with_since_time():
    agg = make({"T": ["A"]})
    feed_hour(agg)
    agg.feed_down(at(9, 58))
    with pytest.raises(NotReady, match=r"재접속 중.*09:58"):
        agg.snapshot(at(10, 0))
    assert "09:58" in agg.status()


def test_gap_after_reconnect_is_missing_not_lumped():
    """9:20~9:40 끊김. 재접속 직후 증가분은 한 구간에 몰지 않고 버리며, 누락 구간이 창을 벗어날 때까지 503."""
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 0), 0)
    for b in range(4):  # 9:00~9:20 정상
        agg.observe("A", at(9, 5 * b + 1), 1e8 * (b + 1))
    agg.feed_down(at(9, 20))
    agg.feed_up(at(9, 40))
    agg.observe("A", at(9, 41), 20e8)  # 끊긴 동안 쌓인 16억 포함 -> 버림
    for b in range(9, 30):
        agg.observe("A", at(9 + (5 * b + 2) // 60, (5 * b + 2) % 60), 20e8 + 1e8 * (b - 8))
    with pytest.raises(NotReady, match="10:40 KST부터 다시 제공"):
        agg.snapshot(at(10, 0))
    # 10:40: 9:40~10:40 창. 재접속 직후 구간(9:40~9:45)의 몰린 증가분은 버려져 0이다.
    assert agg.snapshot(at(10, 40))["themes"][0]["amounts"] == [0.0] + [1.0] * 11
    assert max(agg.stocks["A"].buckets.values()) == 1e8  # 어떤 구간에도 몰리지 않았다


def test_gap_too_late_in_session_says_unavailable_today():
    agg = make({"T": ["A"]})
    agg.feed_down(at(15, 0))
    agg.feed_up(at(15, 10))
    with pytest.raises(NotReady, match="오늘은"):
        agg.snapshot(at(17, 0))


def test_disconnect_after_close_keeps_closing_hour():
    agg = make({"T": ["A"]}, up=(8, 0))
    agg.observe("A", at(9, 0), 0)
    agg.observe("A", at(15, 30), 7e8)
    agg.feed_down(at(16, 30))
    assert agg.snapshot(at(17, 0))["themes"][0]["amounts"][-1] == 7.0


# ---- Codex 리뷰 2: 시간외·역순 체결이 등락률을 덮어쓰지 않기 ----

def test_after_hours_tick_does_not_change_closing_change_rate():
    agg = make({"T": ["A"]}, up=(8, 0))
    agg.observe("A", at(15, 30), 1e8, change=2.0)
    agg.observe("A", at(16, 0), 2e8, change=-5.0)
    assert agg.snapshot(at(17, 0))["themes"][0]["change"] == 2.0


def test_out_of_order_tick_does_not_change_change_rate():
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 50, 30), 5e8, change=3.0)
    agg.observe("A", at(9, 50, 10), 4e8, change=1.0)  # 늦게 도착한 이전 체결
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 3.0


def test_realtime_tick_overrides_rest_seed():
    agg = make({"T": ["A"]})
    agg.seed_change("A", 9.9, at(9, 0, 30))
    agg.observe("A", at(9, 1), 0, change=1.5)
    agg.seed_change("A", 7.0, at(9, 0, 30))  # 이미 값이 있으면 무시
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 1.5


# ---- Codex 재리뷰 2: 장 시작 전 체결은 등락률에 반영하지 않기 ----

def test_pre_open_tick_does_not_set_change_rate():
    """08:50 -3% 체결만 있고 정규장 체결이 없으면 10시 등락률에 나타나지 않는다."""
    agg = make({"T": ["A", "B"]}, up=(8, 40))
    agg.observe("A", at(8, 50), 1e8, change=-3.0)
    agg.observe("B", at(9, 1), 0, change=1.0)
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 1.0
    agg.observe("A", at(9, 0), 2e8, change=0.5)  # 09:00 정각 체결부터 반영
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 0.75


def test_rest_seed_outside_session_ignored():
    agg = make({"T": ["A"]})
    agg.seed_change("A", -3.0, at(8, 50))
    agg.seed_change("A", 4.0, at(16, 0))
    assert agg.stocks["A"].change is None


# ---- Codex 재리뷰 3: 같은 초 역순 체결 ----

def test_same_second_out_of_order_tick_does_not_override_change():
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 30), 10, change=2.0)
    agg.observe("A", at(9, 30), 9, change=-1.0)  # 같은 초, 누적거래대금이 더 작은 이전 체결
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 2.0


def test_same_second_in_order_tick_updates_change():
    agg = make({"T": ["A"]})
    agg.observe("A", at(9, 30), 9, change=-1.0)
    agg.observe("A", at(9, 30), 10, change=2.0)
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 2.0
