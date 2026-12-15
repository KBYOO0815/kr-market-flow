"""키움 실시간 웹소켓(0B 주식체결) 수신기. 끊기면 다시 접속하고 종목을 다시 등록한다."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, time
from typing import Callable

from websockets.asyncio.client import connect

from .aggregator import KST, FlowAggregator
from .kiwoom import KiwoomRest, parse_number

log = logging.getLogger(__name__)

REG_CHUNK = 100
STALL_SECONDS = 60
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


def handle_message(raw: str, agg: FlowAggregator, now: Callable[[], datetime]) -> str | None:
    """메시지 하나를 처리한다. 서버로 다시 보내야 할 응답(PING 에코)이 있으면 돌려준다."""
    try:
        msg = json.loads(raw)
    except json.JSONDecodeError:
        return raw if raw.strip() == "PING" else None
    trnm = msg.get("trnm")
    if trnm == "PING":
        return raw
    if trnm in {"LOGIN", "REG"}:
        code = int(msg.get("return_code", 0) or 0)
        if code != 0:
            raise ConnectionError(f"{trnm} 실패: {code} {msg.get('return_msg', '')}")
        if trnm == "REG":
            agg.feed_up(now())  # 등록 성공이 확인된 뒤부터 '거래 없음'을 0원으로 인정한다
        return None
    if trnm != "REAL":
        return None
    current = now()
    agg.feed_up(current)  # 등록 응답이 없더라도 체결이 오면 등록된 것이다
    for item in msg.get("data") or []:
        if item.get("type") != "0B":
            continue
        values = item.get("values") or {}
        cum = parse_number(values.get(FID_CUM_AMOUNT))
        if cum is None:
            continue
        ts = parse_trade_time(values.get(FID_TIME), current.date()) or current
        code = str(item.get("item", "")).strip().lstrip("A")
        agg.observe(code, ts, abs(cum), parse_number(values.get(FID_CHANGE)))
    return None


async def run_stream(ws_url: str, rest: KiwoomRest, agg: FlowAggregator, stop: asyncio.Event) -> None:
    backoff = 1
    while not stop.is_set():
        last_ok = None  # 마지막으로 메시지를 받은 시각
        try:
            async with connect(ws_url, ping_interval=None, max_queue=None) as ws:
                await ws.send(json.dumps({"trnm": "LOGIN", "token": await rest.token()}))
                handle_message(await asyncio.wait_for(ws.recv(), 10), agg, lambda: datetime.now(KST))
                for reg in reg_messages(agg.codes):
                    await ws.send(json.dumps(reg))
                log.info("실시간 등록 요청: 종목 %d개", len(agg.codes))
                backoff = 1
                while not stop.is_set():
                    # PING도 체결도 STALL_SECONDS 동안 없으면 수신이 멈춘 것으로 보고 재접속한다.
                    raw = await asyncio.wait_for(ws.recv(), STALL_SECONDS)
                    last_ok = datetime.now(KST)
                    reply = handle_message(raw, agg, lambda: datetime.now(KST))
                    if reply is not None:
                        await ws.send(reply)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # 네트워크 끊김, 로그인 실패, 수신 정지 등
            agg.feed_down(last_ok or datetime.now(KST))
            log.warning("실시간 연결 끊김 (%s), %d초 후 재접속", type(e).__name__, backoff)
            try:
                await asyncio.wait_for(stop.wait(), backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 60)
