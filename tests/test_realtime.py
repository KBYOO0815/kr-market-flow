import asyncio
import json
from datetime import datetime

import pytest

from kmf import realtime
from kmf.aggregator import KST, FlowAggregator
from kmf.realtime import Session, handle_message, parse_trade_time, reg_messages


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
    assert handle_message(raw, agg, now, Session()) == raw
    assert agg.up_since is None


def test_login_failure_raises():
    with pytest.raises(ConnectionError):
        handle_message(json.dumps({"trnm": "LOGIN", "return_code": 1, "return_msg": "x"}), agg_for("A"), now, Session())


def test_login_ack_alone_does_not_confirm_feed():
    agg = agg_for("A")
    handle_message(json.dumps({"trnm": "LOGIN", "return_code": 0}), agg, now, Session())
    assert agg.up_since is None


REG_OK = json.dumps({"trnm": "REG", "return_code": 0})


def test_reg_ack_confirms_feed_and_reg_failure_raises():
    agg = agg_for("A")
    handle_message(REG_OK, agg, now, Session(pending_reg=1))
    assert agg.up_since == now()
    with pytest.raises(ConnectionError):
        handle_message(json.dumps({"trnm": "REG", "return_code": 105, "return_msg": "x"}), agg_for("A"), now,
                       Session(pending_reg=1))


# ---- Codex 재리뷰 1: 일부 묶음만 등록되거나 체결만 온 상태는 정상 수신이 아니다 ----

def test_partial_registration_is_not_feed_up():
    """101종목 = REG 두 묶음. 첫 묶음 성공만으로는 정상 수신이 아니고, 둘 다 성공해야 한다."""
    agg = agg_for(*[f"{i:06d}" for i in range(101)])
    regs = reg_messages(agg.codes)
    assert len(regs) == 2
    session = Session(pending_reg=len(regs))
    handle_message(REG_OK, agg, now, session)
    assert agg.up_since is None
    handle_message(REG_OK, agg, now, session)
    assert agg.up_since == now()


def test_real_messages_do_not_confirm_feed():
    agg = agg_for("005930")
    session = Session(pending_reg=1)
    handle_message(json.dumps({"trnm": "REAL", "data": []}), agg, now, session)  # 빈 REAL
    handle_message(json.dumps({"trnm": "REAL"}), agg, now, session)
    handle_message(real("005930", "1000"), agg, now, session)  # 등록 응답 전 체결
    assert agg.up_since is None
    assert agg.stocks["005930"].cum == 1000  # 체결 자체는 기준점으로 기록된다


def test_extra_reg_ack_after_confirm_is_harmless():
    agg = agg_for("A")
    session = Session(pending_reg=1)
    handle_message(REG_OK, agg, now, session)
    handle_message(REG_OK, agg, now, session)
    assert session.pending_reg == 0 and agg.up_since == now()


def test_real_0b_feeds_aggregator_using_trade_time():
    agg = agg_for("005930")
    handle_message(real("005930", "1000"), agg, now, Session())
    handle_message(real("005930", "1003", t="093512", change="-0.42"), agg, now, Session())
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


# ---- Codex 재리뷰: return_code 누락·null, 등록 응답 타임아웃 ----

@pytest.mark.parametrize("value,expected", [
    (0, 0), ("0", 0), (" 0 ", 0), (105, 105), ("-1", -1),
    (None, None), ("", None), ("abc", None), (True, None), (False, None), (0.0, None), ([], None),
])
def test_parse_return_code(value, expected):
    assert realtime.parse_return_code({"return_code": value}) == expected


def test_parse_return_code_missing():
    assert realtime.parse_return_code({}) is None


@pytest.mark.parametrize("trnm", ["LOGIN", "REG"])
@pytest.mark.parametrize("body", [{}, {"return_code": None}, {"return_code": "abc"}, {"return_code": False}])
def test_missing_or_null_return_code_is_not_success(trnm, body):
    agg = agg_for("A")
    session = Session(pending_reg=1)
    with pytest.raises(ConnectionError, match="return_code"):
        handle_message(json.dumps({"trnm": trnm, **body}), agg, now, session)
    assert not session.logged_in
    assert session.pending_reg == 1
    assert agg.up_since is None


def test_string_zero_return_code_is_success():
    agg = agg_for("A")
    session = Session(pending_reg=1)
    handle_message(json.dumps({"trnm": "LOGIN", "return_code": "0"}), agg, now, session)
    handle_message(json.dumps({"trnm": "REG", "return_code": "0"}), agg, now, session)
    assert session.logged_in and agg.up_since == now()


def test_non_object_json_is_ignored():
    assert handle_message("[1, 2]", agg_for("A"), now, Session()) is None
    assert handle_message('"PING"', agg_for("A"), now, Session()) is None


def run_once(monkeypatch, agg, incoming, **timeouts):
    async def go():
        stop = asyncio.Event()
        ws = FakeWs(incoming, stop)
        monkeypatch.setattr(realtime, "connect", lambda *a, **k: ws)
        for name, value in {"STALL_SECONDS": 0.05, "LOGIN_TIMEOUT": 0.05, "REG_ACK_TIMEOUT": 0.05, **timeouts}.items():
            monkeypatch.setattr(realtime, name, value)
        await asyncio.wait_for(realtime.run_stream("wss://x", FakeRest(), agg, stop), 5)
        return ws

    return asyncio.run(go())


def test_reg_ack_timeout_reconnects_without_feed_up(monkeypatch):
    """REG 성공 응답이 끝내 오지 않으면 정상 수신으로 바꾸지 않고 재접속한다. 그 사이 체결은 기준점만 기록."""
    agg = agg_for(*[f"{i:06d}" for i in range(101)])
    ws = run_once(monkeypatch, agg, [json.dumps({"trnm": "LOGIN", "return_code": 0}),
                                     json.dumps({"trnm": "REG", "return_code": 0}),  # 두 묶음 중 하나만
                                     json.dumps({"trnm": "PING"}),
                                     real("000000", "1000")])
    assert [m["trnm"] for m in ws.sent] == ["LOGIN", "REG", "REG", "PING"]
    assert agg.first_up is None and agg.up_since is None
    assert agg.status() == "실시간 등록 확인 대기 중"
    assert agg.stocks["000000"].cum == 1000


def test_login_ack_timeout_sends_no_reg(monkeypatch):
    agg = agg_for("A")
    ws = run_once(monkeypatch, agg, [json.dumps({"trnm": "PING"})])
    assert [m["trnm"] for m in ws.sent] == ["LOGIN", "PING"]
    assert agg.first_up is None


def test_login_ack_after_ping_still_registers(monkeypatch):
    agg = agg_for("A")
    ws = run_once(monkeypatch, agg, [json.dumps({"trnm": "PING"}),
                                     json.dumps({"trnm": "LOGIN", "return_code": 0}),
                                     json.dumps({"trnm": "REG", "return_code": 0})])
    assert [m["trnm"] for m in ws.sent] == ["LOGIN", "PING", "REG"]
    assert agg.first_up is not None


def test_login_without_return_code_sends_no_reg(monkeypatch):
    agg = agg_for("A")
    ws = run_once(monkeypatch, agg, [json.dumps({"trnm": "LOGIN"}), ConnectionResetError()],
                  LOGIN_TIMEOUT=1)
    # return_code 없는 LOGIN은 실패로 보고 재접속해 다시 LOGIN한다. REG는 한 번도 보내지 않는다.
    assert [m["trnm"] for m in ws.sent] == ["LOGIN", "LOGIN"]
    assert agg.first_up is None

def test_no_raw_errors_in_logs(monkeypatch, caplog):
    login = json.dumps({"trnm": "LOGIN", "return_code": 0})
    for phase in ("LOGIN", "REG"):
        failure = json.dumps({"trnm": phase, "return_code": 91, "return_msg": "fake-secret"})
        frames = [login] if phase == "REG" else []
        run_once(monkeypatch, agg_for("A"), frames + [failure, ConnectionResetError("fake-token")])
        assert f"phase={phase} type=ResponseError code=91" in caplog.text
        assert "ConnectionResetError" in caplog.text
        assert "fake-secret" not in caplog.text and "fake-token" not in caplog.text
