"""키움 실시간 웹소켓(0B 주식체결) 수신기. 끊기면 다시 접속하고 종목을 다시 등록한다."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime, time
from typing import Callable

from websockets.asyncio.client import connect

from .aggregator import KST, FlowAggregator
from .kiwoom import KiwoomRest, parse_number

log = logging.getLogger(__name__)

REG_CHUNK = 100
STALL_SECONDS = 60
LOGIN_TIMEOUT = 10  # LOGIN 성공 응답을 기다리는 시간(초)
REG_ACK_TIMEOUT = 10  # 모든 REG 묶음의 성공 응답을 기다리는 시간(초)
FID_CHANGE = "12"  # 등락율
FID_CUM_AMOUNT = "14"  # 누적거래대금
FID_TIME = "20"  # 체결시간 HHMMSS


def reg_messages(codes: list[str], chunk: int = REG_CHUNK) -> list[dict]:
    return [
        {
            "trnm": "REG",
            "grp_no": "1",
            # "1": 기존 등록을 유지하고 덧붙인다(공식 예제 값). 새 연결마다 처음부터 등록한다.
            "refresh": "1",
            "data": [{"item": codes[i : i + chunk], "type": ["0B"]}],
        }
        for i in range(0, len(codes), chunk)
    ]


def parse_trade_time(value, today) -> datetime | None:
    text = str(value or "").strip()
    if len(text) != 6 or not text.isdigit():
        return None
    try:
        return datetime.combine(today, time(int(text[:2]), int(text[2:4]), int(text[4:])), KST)
    except ValueError:
        return None


class ResponseError(ConnectionError):
    def __init__(self, code: int):
        self.code = code
        super().__init__(f"응답 오류 {code}")


def parse_return_code(msg: dict) -> int | None:
    """return_code를 정수로 읽는다. 없거나 null이거나 숫자가 아니면 None(성공으로 보지 않는다)."""
    value = msg.get("return_code")
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


@dataclass
class Session:
    """웹소켓 연결 하나의 상태."""

    logged_in: bool = False
    pending_reg: int = 0  # 아직 성공 응답을 받지 못한 REG 묶음 수


def handle_message(raw: str, agg: FlowAggregator, now: Callable[[], datetime], session: Session) -> str | None:
    """메시지 하나를 처리한다. 서버로 다시 보내야 할 응답(PING 에코)이 있으면 돌려준다."""
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        return raw if raw.strip() == "PING" else None
    if not isinstance(msg, dict):
        return None
    trnm = msg.get("trnm")
    if trnm == "PING":
        return raw
    if trnm in {"LOGIN", "REG"}:
        code = parse_return_code(msg)
        if code is None:
            raise ConnectionError(f"{trnm} 응답에 올바른 return_code가 없습니다")
        if code != 0:
            raise ResponseError(code)
        if trnm == "LOGIN":
            session.logged_in = True
        elif session.pending_reg > 0:
            session.pending_reg -= 1
            if session.pending_reg == 0:
                # 모든 묶음의 등록 성공이 확인된 뒤부터 '거래 없음'을 0원으로 인정한다.
                # 일부 묶음만 등록됐거나 체결(REAL)만 온 상태는 정상 수신으로 보지 않는다.
                agg.feed_up(now())
        return None
    if trnm != "REAL":
        return None
    current = now()
    for item in msg.get("data") or []:
        if not isinstance(item, dict) or item.get("type") != "0B":
            continue
        values = item.get("values") or {}
        cum = parse_number(values.get(FID_CUM_AMOUNT))
        if cum is None:
            continue
        ts = parse_trade_time(values.get(FID_TIME), current.date()) or current
        code = str(item.get("item", "")).strip().lstrip("A")
        agg.observe(code, ts, abs(cum), parse_number(values.get(FID_CHANGE)))
    return None


def _now() -> datetime:
    return datetime.now(KST)


async def _wait_for(ws, agg: FlowAggregator, session: Session, done: Callable[[], bool], timeout: float, what: str):
    """done()이 참이 될 때까지 메시지를 처리한다. timeout 안에 안 되면 TimeoutError."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise TimeoutError(f"{what} 응답을 {timeout:g}초 안에 받지 못했습니다")
        try:
            raw = await asyncio.wait_for(ws.recv(), remaining)
        except asyncio.TimeoutError:
            raise TimeoutError(f"{what} 응답을 {timeout:g}초 안에 받지 못했습니다") from None
        reply = handle_message(raw, agg, _now, session)
        if reply is not None:
            await ws.send(reply)


async def run_stream(ws_url: str, rest: KiwoomRest, agg: FlowAggregator, stop: asyncio.Event) -> None:
    backoff = 1
    while not stop.is_set():
        phase = "CONNECT"
        last_ok = None  # 정상 수신 중 마지막으로 메시지를 받은 시각
        try:
            async with connect(ws_url, ping_interval=None, max_queue=None) as ws:
                phase = "LOGIN"
                session = Session()
                await ws.send(json.dumps({"trnm": "LOGIN", "token": await rest.token()}))
                await _wait_for(ws, agg, session, lambda: session.logged_in, LOGIN_TIMEOUT, "LOGIN")
                phase = "REG"
                regs = reg_messages(agg.codes)
                session.pending_reg = len(regs)
                for reg in regs:
                    await ws.send(json.dumps(reg))
                await _wait_for(ws, agg, session, lambda: session.pending_reg == 0, REG_ACK_TIMEOUT, "REG")
                log.info("실시간 등록 확인: 종목 %d개, %d묶음", len(agg.codes), len(regs))
                phase = "STREAM"
                backoff = 1
                last_ok = _now()
                while not stop.is_set():
                    # PING도 체결도 STALL_SECONDS 동안 없으면 수신이 멈춘 것으로 보고 재접속한다.
                    raw = await asyncio.wait_for(ws.recv(), STALL_SECONDS)
                    last_ok = _now()
                    reply = handle_message(raw, agg, _now, session)
                    if reply is not None:
                        await ws.send(reply)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 네트워크 끊김, 로그인·등록 실패나 무응답, 수신 정지 등
            agg.feed_down(last_ok or _now())
            code = e.code if isinstance(e, ResponseError) else None
            log.warning("실시간 연결 끊김 phase=%s type=%s code=%s retry=%ds",
                        phase, type(e).__name__, code, backoff)
            try:
                await asyncio.wait_for(stop.wait(), backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 60)


