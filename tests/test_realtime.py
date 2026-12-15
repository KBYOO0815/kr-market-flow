import json
from datetime import datetime

import pytest

from kmf.aggregator import KST, FlowAggregator
from kmf.realtime import handle_message, parse_trade_time, reg_messages


def now():
    return datetime(2026, 12, 15, 9, 30, tzinfo=KST)


def real(code, cum, t="091000", change="+1.50"):
    return json.dumps({"trnm": "REAL", "data": [{"type": "0B", "name": "주식체결", "item": code,
                                                 "values": {"10": "+1000", "12": change, "14": cum, "20": t}}]})


def test_ping_is_echoed():
    raw = json.dumps({"trnm": "PING"})
    assert handle_message(raw, FlowAggregator({"T": ["A"]}, now()), now) == raw


def test_login_failure_raises():
    with pytest.raises(ConnectionError):
        handle_message(json.dumps({"trnm": "LOGIN", "return_code": 1, "return_msg": "x"}),
                       FlowAggregator({"T": ["A"]}, now()), now)


def test_real_0b_feeds_aggregator_using_trade_time():
    agg = FlowAggregator({"T": ["005930"]}, now())
    handle_message(real("005930", "1000"), agg, now)
    handle_message(real("005930", "1003", t="093512", change="-0.42"), agg, now)
    stock = agg.stocks["005930"]
    assert stock.buckets == {7: 3.0}
    assert stock.change == -0.42


def test_bad_time_falls_back_to_receive_time():
    assert parse_trade_time("9999", now().date()) is None
    assert parse_trade_time("256000", now().date()) is None
    assert parse_trade_time("093001", now().date()) == datetime(2026, 12, 15, 9, 30, 1, tzinfo=KST)


def test_reg_messages_chunked():
    msgs = reg_messages([f"{i:06d}" for i in range(250)])
    assert [len(m["data"][0]["item"]) for m in msgs] == [100, 100, 50]
    assert all(m["trnm"] == "REG" and m["data"][0]["type"] == ["0B"] for m in msgs)
