"""거래대금 상위 종목 분석용 키움 REST 수집기 (GET /api/flow).

장중 값은 1분마다, 거래원은 5분마다, 테마·60일 일봉·60일 투자자 순매수는 종목별로 하루 한 번 받는다.
조회에 실패한 값은 직전 값을 유지하고, 마지막 성공 시각을 sources에 남긴다.
로그에는 오류 유형만 남기고 응답 원문·시세는 남기지 않는다.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, time, timedelta
from typing import Callable

from .aggregator import KST, NotReady
from .flow import (
    KOSDAQ, KOSPI, Broker, Brokers, DailyBar, IndexNow, IntradayFlow, InvestorDay, MarketInput, StockNow, build,
)
from .kiwoom import KiwoomRest, parse_number

log = logging.getLogger(__name__)

FAST_SECONDS = 60
BROKER_SECONDS = 300
IDLE_SECONDS = 600  # 장 시간 밖 조회 간격
MIN_WAIT = 1  # 갱신 사이 최소 대기(초)
HISTORY_DAYS = 60
MARKETS = {KOSPI: "001", KOSDAQ: "101"}
INDEX_QUERY = {KOSPI: {"mrkt_tp": "0", "inds_cd": "001"}, KOSDAQ: {"mrkt_tp": "1", "inds_cd": "101"}}
PROGRAM_MARKETS = {KOSPI: "P00101", KOSDAQ: "P10102"}
INVESTOR_CODES = {"foreign_m": "6", "institution_m": "7", "other_corp_m": "5"}
FUND_MARKETS = ("8", "60", "70", "90")  # ka10099 시장구분: ETF, ETN, 손실제한 ETN, 변동성 ETN
# 종목정보 리스트를 못 받았을 때만 쓰는 예비 판정. 브랜드 뒤에 공백이 와야 ETF로 본다(HK이노엔 등 오분류 방지).
FUND_BRANDS = (
    "KODEX", "TIGER", "KBSTAR", "RISE", "ACE", "SOL", "HANARO", "ARIRANG", "KOSEF", "PLUS", "TIMEFOLIO",
    "KIWOOM", "1Q", "WON", "BNK", "TREX", "FOCUS", "UNICORN", "VITA", "ITF", "KCGI", "TRUSTON", "마이다스",
    "에셋플러스", "히어로즈", "파워", "HK", "DAISHIN343",
)


def looks_like_fund(name: str) -> bool:
    """이름만으로 본 ETF·ETN 여부(예비). 'KODEX 200', '... ETN', '... ETN(H)'는 참, 'HK이노엔'은 거짓."""
    words = name.strip().upper().replace("(", " ").split()
    if not words:
        return False
    return "ETN" in words or words[0] in {b.upper() for b in FUND_BRANDS}


async def fetch_fund_codes(rest: KiwoomRest) -> set[str]:
    """ka10099 종목정보 리스트에서 ETF·ETN 종목코드를 모은다. 하루 한 번."""
    codes: set[str] = set()
    for market in FUND_MARKETS:
        rows = await rest.request("ka10099", "/api/dostk/stkinfo", {"mrkt_tp": market}, "list")
        codes |= {_code(r.get("code")) for r in rows if r.get("code")}
    return codes


def _code(value) -> str:
    return str(value or "").strip().lstrip("A").split("_")[0]


def _num(row: dict, key: str) -> float | None:
    return parse_number(row.get(key))


# ---------- TR별 조회 ----------

async def fetch_top(rest: KiwoomRest, market: str, limit: int) -> list[StockNow]:
    rows = await rest.request("ka10032", "/api/dostk/rkinfo",
                              {"mrkt_tp": MARKETS[market], "mang_stk_incls": "0", "stex_tp": "1"},
                              "trde_prica_upper", limit=limit)
    out = []
    for row in rows:
        code, name = _code(row.get("stk_cd")), str(row.get("stk_nm", "")).strip()
        price, change, amount = _num(row, "cur_prc"), _num(row, "flu_rt"), _num(row, "trde_prica")
        if code and name and price is not None and change is not None and amount is not None:
            out.append(StockNow(code, name, market, 0, abs(price), change, abs(amount)))
    return out


async def fetch_themes(rest: KiwoomRest, code: str) -> list[str]:
    rows = await rest.request("ka90001", "/api/dostk/thme",
                              {"qry_tp": "2", "stk_cd": code, "date_tp": "1", "thema_nm": "",
                               "flu_pl_amt_tp": "1", "stex_tp": "1"}, "thema_grp")
    return list(dict.fromkeys(str(r.get("thema_nm", "")).strip() for r in rows if r.get("thema_nm")))


async def fetch_daily(rest: KiwoomRest, code: str, today: str) -> list[DailyBar]:
    rows = await rest.request("ka10081", "/api/dostk/chart",
                              {"stk_cd": code, "base_dt": today, "upd_stkpc_tp": "1"},
                              "stk_dt_pole_chart_qry", limit=HISTORY_DAYS + 1)
    bars = []
    for r in rows:
        dt, close, high, low = str(r.get("dt", "")), _num(r, "cur_prc"), _num(r, "high_pric"), _num(r, "low_pric")
        if len(dt) == 8 and dt < today and close and high and low:
            bars.append(DailyBar(dt, abs(close), abs(high), abs(low)))
    return sorted(bars, key=lambda b: b.date)[-HISTORY_DAYS:]


async def fetch_investors(rest: KiwoomRest, code: str, today: str) -> list[InvestorDay]:
    rows = await rest.request("ka10060", "/api/dostk/chart",
                              {"dt": today, "stk_cd": code, "amt_qty_tp": "1", "trde_tp": "0", "unit_tp": "1000"},
                              "stk_invsr_orgn_chart", limit=HISTORY_DAYS + 1)
    days = []
    for r in rows:
        dt = str(r.get("dt", ""))
        ind, frg, org = _num(r, "ind_invsr"), _num(r, "frgnr_invsr"), _num(r, "orgn")
        if len(dt) == 8 and dt < today and None not in (ind, frg, org):
            days.append(InvestorDay(dt, ind, frg, org))
    return sorted(days, key=lambda d: d.date)[-HISTORY_DAYS:]


async def fetch_intraday(rest: KiwoomRest, invsr: str) -> dict[str, float]:
    """ka10063 장중 투자자별 매매: 종목코드 -> 순매수 금액(백만원)."""
    rows = await rest.request("ka10063", "/api/dostk/mrkcond",
                              {"mrkt_tp": "000", "amt_qty_tp": "1", "invsr": invsr, "frgn_all": "0",
                               "smtm_netprps_tp": "0", "stex_tp": "1"}, "opmr_invsr_trde")
    out = {}
    for r in rows:
        code = _code(r.get("stk_cd"))
        amt = _num(r, "netprps_amt")
        if amt is None:
            qty, price = _num(r, "netprps_qty"), _num(r, "cur_prc")
            amt = qty * abs(price) / 1e6 if qty is not None and price else None
        if code and amt is not None:
            out[code] = amt
    return out


async def fetch_program(rest: KiwoomRest, market: str, today: str) -> dict[str, float]:
    rows = await rest.request("ka90004", "/api/dostk/stkinfo",
                              {"dt": today, "mrkt_tp": PROGRAM_MARKETS[market], "stex_tp": "1"},
                              "stk_prm_trde_prst")
    return {_code(r.get("stk_cd")): v for r in rows if (v := _num(r, "netprps_prica")) is not None}


async def fetch_brokers(rest: KiwoomRest, code: str) -> Brokers:
    d = await rest.call("ka10040", "/api/dostk/rkinfo", {"stk_cd": code})

    def side(prefix):
        out = []
        for i in range(1, 6):
            name, qty = str(d.get(f"{prefix}_trde_ori_{i}", "")).strip(), _num(d, f"{prefix}_trde_ori_qty_{i}")
            if name and qty is not None:
                out.append(Broker(name, abs(qty)))
        return out

    return Brokers(side("buy"), side("sel"), _num(d, "frgn_buy_prsm_sum"), _num(d, "frgn_sel_prsm_sum"))


async def fetch_index_now(rest: KiwoomRest, market: str) -> IndexNow | None:
    d = await rest.call("ka20001", "/api/dostk/sect", INDEX_QUERY[market])
    value, change = _num(d, "cur_prc"), _num(d, "flu_rt")
    return IndexNow(abs(value), change) if value and change is not None else None


async def fetch_index_daily(rest: KiwoomRest, market: str, today: str) -> list[float]:
    rows = await rest.request("ka20006", "/api/dostk/chart",
                              {"inds_cd": MARKETS[market], "base_dt": today}, "inds_dt_pole_qry",
                              limit=HISTORY_DAYS + 1)
    pairs = sorted((str(r.get("dt", "")), abs(v)) for r in rows if (v := _num(r, "cur_prc")))
    return [v for dt, v in pairs if len(dt) == 8 and dt < today][-HISTORY_DAYS:]


def align_index_scale(now: IndexNow | None, closes: list[float]) -> list[float]:
    """ka20006 일봉은 지수×100으로 온다(명세). 현재가와 자릿수가 다르면 맞춘다."""
    if not now or not closes or not now.value:
        return closes
    ratio = closes[-1] / now.value
    return [c / 100 for c in closes] if ratio > 20 else closes


# ---------- 수집기 ----------

class FlowCollector:
    """세 갈래로 나눠 돈다. 1분 갱신(순위·지수·장중 수급)은 다른 조회가 밀려 있어도 늦어지지 않게 따로 돈다.
    REST 클라이언트의 호출 간격 제한을 함께 쓰므로 전체 호출 속도는 그대로다."""

    def __init__(self, rest: KiwoomRest, top_n: int = 100, include_funds: bool = False,
                 clock: Callable[[], datetime] = lambda: datetime.now(KST)):
        self.rest, self.top_n, self.include_funds, self.clock = rest, top_n, include_funds, clock
        self._reset_day("")

    def _reset_day(self, day: str) -> None:
        self.day = day
        self.updated_at: datetime | None = None  # 순위를 마지막으로 모두 받은 시각 = 응답 asOf
        self.sources: dict[str, str] = {}  # 조회 이름 -> 마지막 성공 시각
        self.failures: dict[str, str] = {}  # 조회 이름 -> 마지막 실패 오류 유형(성공하면 지움)
        self.fund_codes: set[str] | None = None
        self.stocks: list[StockNow] = []
        self.themes: dict[str, list[str]] = {}
        self.daily: dict[str, list[DailyBar]] = {}
        self.investors: dict[str, list[InvestorDay]] = {}
        self.intraday: dict[str, IntradayFlow] = {}
        self.brokers: dict[str, Brokers] = {}
        self.index_now: dict[str, IndexNow] = {}
        self.index_daily: dict[str, list[float]] = {}

    def _roll_day(self) -> str:
        today = self.clock().strftime("%Y%m%d")
        if today != self.day:
            self._reset_day(today)
        return today

    async def _try(self, name: str, coro):
        try:
            result = await coro
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.failures[name] = type(e).__name__
            log.warning("flow 조회 실패 source=%s type=%s", name, type(e).__name__)
            return None
        self.sources[name] = self.clock().isoformat(timespec="seconds")
        self.failures.pop(name, None)
        return result

    def _is_fund(self, s: StockNow) -> bool:
        if self.fund_codes is not None:
            return s.code in self.fund_codes
        return looks_like_fund(s.name)

    async def refresh_fast(self) -> None:
        today = self._roll_day()
        if self.fund_codes is None and not self.include_funds:
            self.fund_codes = await self._try("fundList", fetch_fund_codes(self.rest))
        merged, complete = [], True
        for market in (KOSPI, KOSDAQ):
            rows = await self._try(f"top:{market}", fetch_top(self.rest, market, self.top_n * 2))
            if rows is None:  # 실패한 시장은 직전 값을 쓰고, asOf는 갱신하지 않는다
                rows, complete = [s for s in self.stocks if s.market == market], False
            merged += [s for s in rows if self.include_funds or not self._is_fund(s)]
        merged.sort(key=lambda s: -s.amount_m)
        self.stocks = [StockNow(s.code, s.name, s.market, i + 1, s.price, s.change, s.amount_m)
                       for i, s in enumerate(merged[: self.top_n])]
        if complete:
            self.updated_at = self.clock()
        for market in (KOSPI, KOSDAQ):
            idx = await self._try(f"index:{market}", fetch_index_now(self.rest, market))
            if idx:
                self.index_now[market] = idx
        # 조회에 성공한 원천은 응답에 없는 종목을 None(결측)으로 바꾸고, 실패한 원천은 직전 값을 유지한다.
        # 유지된 값인지는 failures와 sources의 마지막 성공 시각으로 구분한다.
        flows: dict[str, dict[str, float]] = {}
        for field_name, invsr in INVESTOR_CODES.items():
            got = await self._try(f"investor:{field_name}", fetch_intraday(self.rest, invsr))
            if got is not None:
                flows[field_name] = got
        program: dict[str, float] = {}
        program_ok = True
        for market in (KOSPI, KOSDAQ):
            got = await self._try(f"program:{market}", fetch_program(self.rest, market, today))
            if got is None:
                program_ok = False
            else:
                program.update(got)
        intraday = {}
        for s in self.stocks:
            old = self.intraday.get(s.code, IntradayFlow())
            values = {f: (flows[f].get(s.code) if f in flows else getattr(old, f)) for f in INVESTOR_CODES}
            prog = program.get(s.code) if program_ok else program.get(s.code, old.program_m)
            intraday[s.code] = IntradayFlow(**values, program_m=prog)
        self.intraday = intraday

    async def refresh_history(self) -> bool:
        """새로 순위에 든 종목의 테마·60일 일봉·60일 투자자 순매수와 지수 일봉을 하루 한 번 받는다.
        받을 것이 남아 있었으면 True."""
        self._roll_day()
        did = False
        for market in (KOSPI, KOSDAQ):
            if market not in self.index_daily:
                did = True
                closes = await self._try(f"indexDaily:{market}", fetch_index_daily(self.rest, market, self.day))
                if closes is not None:
                    self.index_daily[market] = closes
        for s in list(self.stocks):
            for cache, name, fetch in (
                (self.themes, "themes", lambda c: fetch_themes(self.rest, c)),
                (self.daily, "daily", lambda c: fetch_daily(self.rest, c, self.day)),
                (self.investors, "investors60", lambda c: fetch_investors(self.rest, c, self.day)),
            ):
                if s.code not in cache:
                    did = True
                    got = await self._try(name, fetch(s.code))
                    if got is not None:
                        cache[s.code] = got
        return did

    async def refresh_brokers(self) -> None:
        self._roll_day()
        current = {s.code for s in self.stocks}
        for s in list(self.stocks):
            got = await self._try("brokers", fetch_brokers(self.rest, s.code))
            if got is not None:
                self.brokers[s.code] = got
        for code in list(self.brokers):  # 순위에서 빠진 종목의 거래원은 버린다
            if code not in current:
                del self.brokers[code]

    async def _loop(self, stop: asyncio.Event, step, interval: Callable[[datetime], float]) -> None:
        while not stop.is_set():
            started = self.clock()
            try:
                await step()
            except asyncio.CancelledError:
                raise
            except Exception as e:  # 한 갈래가 죽어도 나머지는 돈다
                self.failures["loop"] = type(e).__name__
                log.warning("flow 갱신 실패 type=%s", type(e).__name__)
            wait = interval(started) - (self.clock() - started).total_seconds()
            try:
                await asyncio.wait_for(stop.wait(), max(wait, MIN_WAIT))
            except asyncio.TimeoutError:
                pass

    async def run(self, stop: asyncio.Event) -> None:
        def fast(ts):
            return FAST_SECONDS if in_session(ts) else IDLE_SECONDS

        async def history():
            # 남은 것이 있으면 곧바로 다음 차례, 없으면 잠시 쉰다
            self._history_pending = await self.refresh_history()

        self._history_pending = True
        await asyncio.gather(
            self._loop(stop, self.refresh_fast, fast),
            self._loop(stop, history, lambda ts: 5 if self._history_pending else 30),
            self._loop(stop, self.refresh_brokers,
                       lambda ts: BROKER_SECONDS if in_session(ts) else IDLE_SECONDS),
        )

    def snapshot(self) -> dict:
        if not self.stocks or self.updated_at is None:
            raise NotReady("거래대금 상위 종목을 불러오는 중입니다")
        index_daily = {m: align_index_scale(self.index_now.get(m), c) for m, c in self.index_daily.items()}
        body = build(MarketInput(self.updated_at, self.stocks, self.themes, self.intraday, self.brokers,
                                 self.daily, self.investors, self.index_now, index_daily))
        now = self.clock()
        body["generatedAt"] = now.isoformat(timespec="seconds")
        body["session"] = session_label(now)
        body["fundFilter"] = "off" if self.include_funds else ("list" if self.fund_codes is not None else "name")
        body["sources"] = dict(sorted(self.sources.items()))
        body["failures"] = dict(sorted(self.failures.items()))
        return body


def in_session(ts: datetime) -> bool:
    ts = ts.astimezone(KST)
    return ts.weekday() < 5 and time(8, 50) <= ts.time() <= time(15, 40)


def session_label(ts: datetime) -> str:
    t = ts.astimezone(KST).time()
    if t < time(9, 0):
        return "pre"
    if t <= time(15, 30):
        return "open"
    return "closed"
