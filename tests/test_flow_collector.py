import asyncio
import json
from datetime import datetime

import httpx
import pytest

from kmf import kiwoom
from kmf.aggregator import KST, NotReady
from kmf.flow import IndexNow
from kmf.flow_collector import FlowCollector, align_index_scale, looks_like_fund, session_label
from kmf.kiwoom import KiwoomRest, parse_number

NOW = datetime(2026, 12, 21, 10, 30, tzinfo=KST)  # 월요일


def top_rows(prefix, n, start_amount):
    return [{"stk_cd": f"{prefix}{i:05d}", "stk_nm": f"종목{prefix}{i}", "cur_prc": f"-{1000 + i}",
             "flu_rt": "+1.50" if i % 2 else "-0.50", "trde_prica": str(start_amount - i * 10)} for i in range(n)]


FUNDS = {"8": [{"code": "399999", "name": "KODEX 레버리지"}], "60": [{"code": "500001", "name": "가상 ETN"}],
         "70": [], "90": []}


def fake_kiwoom(fail=(), drop=()):
    """drop: 다음 응답에서 뺄 종목코드(정상 응답인데 그 종목만 없는 경우)."""
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        api = request.headers.get("api-id")
        body = json.loads(request.content)
        calls.append(api)
        if request.url.path == "/oauth2/token":
            return httpx.Response(200, json={"return_code": 0, "token": "t", "expires_dt": "20991231235959"})
        if api in fail:
            return httpx.Response(200, json={"return_code": 1999, "return_msg": "fake-secret"})
        ok = {"return_code": 0}
        if api == "ka10099":
            return httpx.Response(200, json={**ok, "list": FUNDS[body["mrkt_tp"]]})
        if api == "ka10032":
            rows = top_rows("1", 4, 5000) if body["mrkt_tp"] == "001" else top_rows("2", 3, 4995)
            rows.append({"stk_cd": "399999", "stk_nm": "KODEX 레버리지", "cur_prc": "10000", "flu_rt": "1.0",
                         "trde_prica": "999999"})
            # 일반 주식인데 이름이 ETF 브랜드로 시작하는 종목
            rows.append({"stk_cd": "195940", "stk_nm": "HK이노엔", "cur_prc": "40000", "flu_rt": "2.0",
                         "trde_prica": "100"})
            return httpx.Response(200, json={**ok, "trde_prica_upper": rows})
        if api == "ka20001":
            return httpx.Response(200, json={**ok, "cur_prc": "+2600.50" if body["inds_cd"] == "001" else "-800.00",
                                             "flu_rt": "+1.00" if body["inds_cd"] == "001" else "-2.00"})
        if api == "ka10063":
            amt = {"6": "+500", "7": "-200", "5": "+10"}[body["invsr"]]
            rows = [{"stk_cd": "100000", "netprps_amt": amt},
                    {"stk_cd": "100001", "netprps_qty": "--1000", "cur_prc": "+1001"}]
            return httpx.Response(200, json={**ok, "opmr_invsr_trde": [r for r in rows if r["stk_cd"] not in drop]})
        if api == "ka90004":
            rows = [{"stk_cd": "100000", "netprps_prica": "+300"}]
            return httpx.Response(200, json={**ok, "stk_prm_trde_prst": [r for r in rows if r["stk_cd"] not in drop]})
        if api == "ka20006":
            return httpx.Response(200, json={**ok, "inds_dt_pole_qry": [
                {"dt": f"202612{d:02d}", "cur_prc": "250000"} for d in range(1, 22)]})
        if api == "ka90001":
            names = {"100000": ["반도체", "HBM"], "200000": ["반도체"]}.get(body["stk_cd"], [])
            return httpx.Response(200, json={**ok, "thema_grp": [{"thema_grp_cd": "1", "thema_nm": n} for n in names]})
        if api == "ka10081":
            return httpx.Response(200, json={**ok, "stk_dt_pole_chart_qry": [
                {"dt": f"202612{d:02d}", "cur_prc": str(900 + d), "high_pric": str(910 + d), "low_pric": str(890 + d)}
                for d in range(21, 0, -1)]})  # 최신순, 오늘(21일) 포함
        if api == "ka10060":
            return httpx.Response(200, json={**ok, "stk_invsr_orgn_chart": [
                {"dt": f"202612{d:02d}", "ind_invsr": "-30", "frgnr_invsr": "+20", "orgn": "+10"} for d in range(1, 22)]})
        if api == "ka10040":
            return httpx.Response(200, json={**ok, "buy_trde_ori_1": "가증권", "buy_trde_ori_qty_1": "+5000",
                                             "sel_trde_ori_1": "나증권", "sel_trde_ori_qty_1": "-3000",
                                             "frgn_buy_prsm_sum": "+2000", "frgn_sel_prsm_sum": "-500"})
        return httpx.Response(404)

    return calls, handler


def collector(handler, clock=lambda: NOW, **kw):
    kiwoom.PAGE_DELAY = 0
    rest = KiwoomRest("https://mock", "k", "s", httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    rest.min_interval = 0
    return FlowCollector(rest, clock=clock, **kw)


def swap(c, handler):
    c.rest._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))


def refresh_all(c):
    async def go():
        await c.refresh_fast()
        await c.refresh_history()
        await c.refresh_brokers()

    asyncio.run(go())


def test_collects_top_n_excluding_funds_and_builds_snapshot():
    calls, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    with pytest.raises(NotReady):
        c.snapshot()
    refresh_all(c)
    snap = c.snapshot()
    codes = [s["code"] for s in snap["stocks"]]
    assert codes == ["100000", "200000", "100001", "200001", "100002"]  # 거래대금 순, ETF 제외
    s = snap["stocks"][0]
    assert s["price"] == 1000 and s["market"] == "KOSPI" and s["amount"] == 50.0
    assert s["themes"] == ["반도체", "HBM"]
    assert s["today"]["foreign"] == 5.0 and s["today"]["institution"] == -2.0 and s["today"]["program"] == 3.0
    assert s["today"]["individual"] == -3.1
    assert s["brokers"]["buy"][0] == {"name": "가증권", "qty": 5000}
    assert s["trend"]["days"] == 20  # 오늘(21일) 일봉은 제외
    assert s["investors"]["d5"]["foreign"] == 1.0
    assert snap["index"]["KOSPI"]["value"] == 2600.5
    assert snap["index"]["KOSPI"]["return20"] == round((2600.5 / 2500 - 1) * 100, 2)  # 일봉 ×100 보정
    # 수량만 온 종목: --1000주 × 1001원 = -1.001백만원
    assert snap["stocks"][2]["today"]["foreign"] == round(-1.001 / 100, 1)
    assert snap["session"] == "open" and "top:KOSPI" in snap["sources"] and snap["failures"] == {}
    assert snap["asOf"] == NOW.isoformat() and snap["fundFilter"] == "list"
    themes = {t["name"]: t for t in snap["themes"]}
    assert themes["반도체"]["codes"] == ["100000", "200000"]


def test_failed_source_keeps_previous_values_and_is_reported(caplog):
    calls, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    refresh_all(c)
    _, failing = fake_kiwoom(fail=("ka10063", "ka10032"))
    swap(c, failing)
    asyncio.run(c.refresh_fast())
    snap = c.snapshot()
    assert snap["stocks"][0]["today"]["foreign"] == 5.0  # 직전 값 유지
    assert len(snap["stocks"]) == 5
    assert snap["failures"]["investor:foreign_m"] == "KiwoomError"
    assert "fake-secret" not in caplog.text


def test_history_loaded_once_per_code():
    calls, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    refresh_all(c)
    n = calls.count("ka10081")
    asyncio.run(c.refresh_history())
    assert calls.count("ka10081") == n == 5


def test_include_funds_option():
    _, handler = fake_kiwoom()
    c = collector(handler, top_n=3, include_funds=True)
    asyncio.run(c.refresh_fast())
    assert c.stocks[0].code == "399999"


# ---- Codex 리뷰 #6 ----

def test_fund_list_excludes_etf_but_keeps_stock_with_brand_like_name():
    """ETF는 ka10099 목록으로 빼고, 'HK이노엔'처럼 브랜드로 시작하는 일반 종목은 남긴다."""
    _, handler = fake_kiwoom()
    c = collector(handler, top_n=20)
    asyncio.run(c.refresh_fast())
    codes = [s.code for s in c.stocks]
    assert "399999" not in codes and "195940" in codes
    assert c.snapshot()["fundFilter"] == "list"


def test_name_fallback_when_fund_list_fails():
    _, handler = fake_kiwoom(fail=("ka10099",))
    c = collector(handler, top_n=20)
    asyncio.run(c.refresh_fast())
    codes = [s.code for s in c.stocks]
    assert "399999" not in codes and "195940" in codes
    snap = c.snapshot()
    assert snap["fundFilter"] == "name" and snap["failures"]["fundList"] == "KiwoomError"


def test_looks_like_fund_word_boundary():
    for name in ("KODEX 200", "TIGER 미국S&P500", "HK 블룸버그 ETF", "신한 레버리지 WTI원유 선물 ETN",
                 "삼성 인버스 2X 코스닥150 ETN(H)", "파워 고배당저변동성"):
        assert looks_like_fund(name), name
    for name in ("HK이노엔", "파워로직스", "SOLUM", "ACEMTECH", "삼성전자", "에이스테크", "PLUSWAVE", ""):
        assert not looks_like_fund(name), name


def test_successful_response_without_stock_clears_previous_flow():
    """정상 응답에서 빠진 종목의 장중 수급·프로그램 값은 직전 값을 남기지 않고 결측(None)으로 둔다."""
    _, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    asyncio.run(c.refresh_fast())
    assert c.intraday["100000"].foreign_m == 500 and c.intraday["100000"].program_m == 300
    _, dropped = fake_kiwoom(drop=("100000",))
    swap(c, dropped)
    asyncio.run(c.refresh_fast())
    flow = c.intraday["100000"]
    assert flow.foreign_m is None and flow.institution_m is None and flow.program_m is None
    assert c.snapshot()["failures"] == {}


def test_failed_refresh_keeps_values_but_not_asof():
    """순위 조회가 실패하면 직전 값을 보여 주되 asOf는 마지막으로 모두 성공한 시각으로 남는다."""
    times = [NOW]
    _, handler = fake_kiwoom()
    c = collector(handler, clock=lambda: times[-1], top_n=5)
    asyncio.run(c.refresh_fast())
    times.append(NOW.replace(minute=31))
    _, failing = fake_kiwoom(fail=("ka10032",))
    swap(c, failing)
    asyncio.run(c.refresh_fast())
    snap = c.snapshot()
    assert snap["asOf"] == NOW.isoformat()
    assert snap["generatedAt"] == times[-1].isoformat(timespec="seconds")
    assert snap["failures"]["top:KOSPI"] == "KiwoomError" and len(snap["stocks"]) == 5


def test_day_change_resets_sources_and_failures():
    times = [NOW]
    _, failing = fake_kiwoom(fail=("ka10040",))
    c = collector(failing, clock=lambda: times[-1], top_n=5)
    refresh_all(c)
    assert c.failures.get("brokers") and c.sources
    times.append(NOW.replace(day=22))
    _, handler = fake_kiwoom()
    swap(c, handler)
    asyncio.run(c.refresh_fast())
    assert "brokers" not in c.failures and all(v.startswith("2026-12-22") for v in c.sources.values())


def test_fast_refresh_not_blocked_by_history(monkeypatch):
    """처음 수백 건의 테마·60일 조회가 밀려 있어도 1분 갱신은 따로 돈다."""
    from kmf import flow_collector

    _, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    order = []

    async def slow_history():
        order.append("history-start")
        await asyncio.sleep(0.3)
        order.append("history-end")
        return True

    async def fast():
        order.append("fast")

    async def brokers():
        pass

    monkeypatch.setattr(c, "refresh_history", slow_history)
    monkeypatch.setattr(c, "refresh_fast", fast)
    monkeypatch.setattr(c, "refresh_brokers", brokers)
    monkeypatch.setattr(flow_collector, "FAST_SECONDS", 0.05)
    monkeypatch.setattr(flow_collector, "IDLE_SECONDS", 0.05)
    monkeypatch.setattr(flow_collector, "MIN_WAIT", 0.01)

    async def go():
        stop = asyncio.Event()
        task = asyncio.create_task(c.run(stop))
        await asyncio.sleep(0.2)
        stop.set()
        await asyncio.wait_for(task, 3)

    asyncio.run(go())
    # 테마·60일 조회 한 번(0.3초)이 끝나기 전에 1분 갱신(여기서는 0.05초)이 여러 번 돌았다
    before = order[: order.index("history-end")] if "history-end" in order else order
    assert before.count("fast") >= 2


def test_helpers():
    assert parse_number("--30000") == -30000 and parse_number("+-5") == -5 and parse_number("++7") == 7
    assert align_index_scale(IndexNow(2600, 1), [250000.0, 260000.0]) == [2500.0, 2600.0]
    assert align_index_scale(IndexNow(2600, 1), [2500.0]) == [2500.0]
    assert session_label(datetime(2026, 12, 21, 8, 59, tzinfo=KST)) == "pre"
    assert session_label(datetime(2026, 12, 21, 15, 31, tzinfo=KST)) == "closed"
