from datetime import datetime

import pytest

from kmf.aggregator import KST, FlowAggregator, NotReady, bucket_index


def at(h, m, s=0):
    return datetime(2026, 12, 15, h, m, s, tzinfo=KST)


def feed_hour(agg, code="A", start=(9, 0), per_bucket=1e8, buckets=12):
    """구간마다 per_bucket원씩 늘어나는 누적 체결을 넣는다."""
    cum = 0.0
    h, m = start
    agg.observe(code, at(h, m), cum)
    for b in range(buckets):
        minute = m + 5 * b
        cum += per_bucket
        agg.observe(code, at(h + (minute + 2) // 60, (minute + 2) % 60), cum)
    return cum


def test_bucket_index():
    assert bucket_index(at(8, 59)) == -1
    assert bucket_index(at(9, 0)) == 0
    assert bucket_index(at(9, 4, 59)) == 0
    assert bucket_index(at(9, 5)) == 1
    assert bucket_index(at(15, 30)) == 77


def test_twelve_buckets_in_eok_won():
    agg = FlowAggregator({"반도체": ["A", "B"]}, at(9, 0))
    feed_hour(agg, "A", per_bucket=1e8)
    feed_hour(agg, "B", per_bucket=2.5e8)
    snap = agg.snapshot(at(10, 0, 1))
    assert snap["asOf"] == "2026-12-15T10:00:00+09:00"
    assert snap["themes"][0]["amounts"] == [3.5] * 12


def test_unit_conversion_million_won():
    agg = FlowAggregator({"T": ["A"]}, at(9, 0), unit_won=1_000_000)
    agg.observe("A", at(9, 0), 0)
    for b in range(12):
        agg.observe("A", at(9, 5 * b + 1), 100 * (b + 1))  # 100백만원 = 1억
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"] == [1.0] * 12


def test_duplicate_and_replayed_ticks_not_double_counted():
    agg = FlowAggregator({"T": ["A"]}, at(9, 0))
    agg.observe("A", at(9, 0), 0)
    for b in range(12):
        ts, cum = at(9, 5 * b + 1), 1e8 * (b + 1)
        agg.observe("A", ts, cum)
        agg.observe("A", ts, cum)  # 중복
    # 재접속 뒤 이미 받은 체결이 다시 오는 경우
    for b in range(12):
        agg.observe("A", at(9, 5 * b + 1), 1e8 * (b + 1))
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"] == [1.0] * 12


def test_reconnect_gap_keeps_total():
    """끊긴 동안의 거래대금은 재접속 후 첫 체결 구간에 들어가며 합계는 보존된다."""
    agg = FlowAggregator({"T": ["A"]}, at(9, 0))
    agg.observe("A", at(9, 0), 0)
    agg.observe("A", at(9, 1), 1e8)
    agg.observe("A", at(9, 21), 5e8)  # 9:05~9:20 끊김
    for b in range(5, 12):
        agg.observe("A", at(9, 5 * b + 1), 5e8 + 1e8 * (b - 4))
    amounts = agg.snapshot(at(10, 0))["themes"][0]["amounts"]
    assert sum(amounts) == pytest.approx(12.0)
    assert amounts[:5] == [1.0, 0.0, 0.0, 0.0, 4.0]


def test_first_observation_is_baseline_only():
    agg = FlowAggregator({"T": ["A"]}, at(9, 0))
    agg.observe("A", at(9, 3), 50e8)  # 장 초반부터 쌓인 누적값
    agg.observe("A", at(9, 4), 51e8)
    assert agg.snapshot(at(10, 0))["themes"][0]["amounts"][0] == 1.0


def test_not_ready_until_one_hour_after_start():
    agg = FlowAggregator({"T": ["A"]}, at(9, 2))  # 9:02 시작 -> 9:05 구간부터 완전
    feed_hour(agg)
    with pytest.raises(NotReady):
        agg.snapshot(at(10, 0))
    with pytest.raises(NotReady):
        agg.snapshot(at(8, 50))
    agg.snapshot(at(10, 5))


def test_after_close_returns_last_hour_and_ignores_after_hours():
    agg = FlowAggregator({"T": ["A"]}, at(8, 0))
    agg.observe("A", at(9, 0), 0)
    agg.observe("A", at(15, 30, 0), 7e8)
    agg.observe("A", at(16, 10), 9e8)  # 시간외
    snap = agg.snapshot(at(17, 0))
    assert snap["asOf"] == "2026-12-15T15:30:00+09:00"
    assert snap["themes"][0]["amounts"][-1] == 7.0


def test_change_is_mean_of_known_constituents():
    agg = FlowAggregator({"T": ["A", "B", "C"]}, at(9, 0))
    agg.seed_change("A", 1.0)
    agg.observe("B", at(9, 1), 0, change=-2.0)
    agg.observe("B", at(9, 2), 1, change=4.0)
    assert agg.snapshot(at(10, 0))["themes"][0]["change"] == 2.5


def test_stock_in_two_themes_counts_in_both():
    agg = FlowAggregator({"X": ["A"], "Y": ["A", "B"]}, at(9, 0))
    feed_hour(agg, "A")
    snap = {t["name"]: t["amounts"][0] for t in agg.snapshot(at(10, 0))["themes"]}
    assert snap == {"X": 1.0, "Y": 1.0}


def test_unknown_code_and_previous_day_ignored():
    agg = FlowAggregator({"T": ["A"]}, at(9, 0))
    agg.observe("ZZZ", at(9, 1), 1)
    agg.observe("A", datetime(2026, 12, 14, 15, 0, tzinfo=KST), 1)
    assert agg.stocks["A"].cum is None
