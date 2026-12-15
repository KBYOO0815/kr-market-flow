import asyncio
import json
from datetime import datetime

import pytest

from kmf import realtime
from kmf.aggregator import KST, FlowAggregator
from kmf.realtime import handle_message, parse_trade_time, reg_messages


def now():
    return datetime(2026, 12, 15, 9, 30, tzinfo=KST)


def agg_for(*codes):
    return FlowAggregator({"T": list(codes)}, now().date())


def real(code, cum, t="091000", change="+1.50"):
    return json.dumps({"trnm": "REAL", "data": [{"type": "0B", "name": "주식체결", "item": code,
                                                 "values": {"10": "+1000", "12": change, "14": cum, "20": t}}]})


def test_ping_is_echoed_and_does_not_confirm_feed():
    agg = agg_for("A")
    raw = json.dumps({"trnm": "PING"})
    assert handle_message(raw, agg, now) == raw
    assert agg.up_since is None


def test_login_failure_raises():
    with pytest.raises(ConnectionError):
        handle_message(json.dumps({"trnm": "LOGIN", "return_code": 1, "return_msg": "x"}), agg_for("A"), now)


def test_login_ack_alone_does_not_confirm_feed():
    agg = agg_for("A")
    handle_message(json.dumps({"trnm": "LOGIN", "return_code": 0}), agg, now)
    assert agg.up_since is None


def test_reg_ack_confirms_feed_and_reg_failure_raises():
    agg = agg_for("A")
    handle_message(json.dumps({"trnm": "REG", "return_code": 0}), agg, now)
    assert agg.up_since == now()
    with pytest.raises(ConnectionError):
        handle_message(json.dumps({"trnm": "REG", "return_code": 105, "return_msg": "x"}), agg_for("A"), now)


def test_real_0b_feeds_aggregator_using_trade_time():
    agg = agg_for("005930")
    handle_message(real("005930", "1000"), agg, now)
    handle_message(real("005930", "1003", t="093512", change="-0.42"), agg, now)
    stock = agg.stocks["005930"]
    assert agg.up_since == now()  # 체결 수신도 등록 확인으로 본다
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


class FakeWs:
    def __init__(self, incoming, stop):
        self.incoming, self.stop, self.sent = list(incoming), stop, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def send(self, msg):
        self.sent.append(json.loads(msg))

    async def recv(self):
        if not self.incoming:
            self.stop.set()
            await asyncio.sleep(3600)  # 수신 정지: STALL_SECONDS에 걸려야 한다
        item = self.incoming.pop(0)
        if isinstance(item, Exception):
            self.stop.set()
            raise item
        return item


class FakeRest:
    async def token(self):
        return "tok"


@pytest.mark.parametrize("ending", ["stall", "drop"])
def test_run_stream_marks_feed_down_on_stall_or_drop(monkeypatch, ending):
    agg = agg_for("005930")
    incoming = [json.dumps({"trnm": "LOGIN", "return_code": 0}),
                json.dumps({"trnm": "REG", "return_code": 0}),
                real("005930", "1000")]
    if ending == "drop":
        incoming.append(ConnectionResetError("끊김"))

    async def go():
        stop = asyncio.Event()
        ws = FakeWs(incoming, stop)
        monkeypatch.setattr(realtime, "connect", lambda *a, **k: ws)
        monkeypatch.setattr(realtime, "STALL_SECONDS", 0.05)
        await asyncio.wait_for(realtime.run_stream("wss://x", FakeRest(), agg, stop), 5)
        return ws

    ws = asyncio.run(go())
    assert ws.sent[0] == {"trnm": "LOGIN", "token": "tok"}
    assert ws.sent[1]["trnm"] == "REG"
    assert agg.up_since is None and agg.first_up is not None
    assert len(agg.intervals) == 1
    assert agg.status().startswith("실시간 수신 끊김")
