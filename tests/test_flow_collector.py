import asyncio
import json
from datetime import datetime

import httpx
import pytest

from kmf import kiwoom
from kmf.aggregator import KST, NotReady
from kmf.flow import IndexNow
from kmf.flow_collector import FlowCollector, align_index_scale, is_fund, session_label
from kmf.kiwoom import KiwoomRest, parse_number

NOW = datetime(2026, 12, 21, 10, 30, tzinfo=KST)  # 월요일


def top_rows(prefix, n, start_amount):
    return [{"stk_cd": f"{prefix}{i:05d}", "stk_nm": f"종목{prefix}{i}", "cur_prc": f"-{1000 + i}",
             "flu_rt": "+1.50" if i % 2 else "-0.50", "trde_prica": str(start_amount - i * 10)} for i in range(n)]


def fake_kiwoom(fail=()):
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
        if api == "ka10032":
            rows = top_rows("1", 4, 5000) if body["mrkt_tp"] == "001" else top_rows("2", 3, 4995)
            rows.append({"stk_cd": "399999", "stk_nm": "KODEX 레버리지", "cur_prc": "10000", "flu_rt": "1.0",
                         "trde_prica": "999999"})
            return httpx.Response(200, json={**ok, "trde_prica_upper": rows})
        if api == "ka20001":
            return httpx.Response(200, json={**ok, "cur_prc": "+2600.50" if body["inds_cd"] == "001" else "-800.00",
                                             "flu_rt": "+1.00" if body["inds_cd"] == "001" else "-2.00"})
        if api == "ka10063":
            amt = {"6": "+500", "7": "-200", "5": "+10"}[body["invsr"]]
            return httpx.Response(200, json={**ok, "opmr_invsr_trde": [
                {"stk_cd": "100000", "netprps_amt": amt},
                {"stk_cd": "100001", "netprps_qty": "--1000", "cur_prc": "+1001"}]})
        if api == "ka90004":
            return httpx.Response(200, json={**ok, "stk_prm_trde_prst": [{"stk_cd": "100000", "netprps_prica": "+300"}]})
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


def collector(handler, **kw):
    kiwoom.PAGE_DELAY = 0
    rest = KiwoomRest("https://mock", "k", "s", httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    rest.min_interval = 0
    return FlowCollector(rest, clock=lambda: NOW, **kw)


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
    themes = {t["name"]: t for t in snap["themes"]}
    assert themes["반도체"]["codes"] == ["100000", "200000"]


def test_failed_source_keeps_previous_values_and_is_reported(caplog):
    calls, handler = fake_kiwoom()
    c = collector(handler, top_n=5)
    refresh_all(c)
    _, failing = fake_kiwoom(fail=("ka10063", "ka10032"))
    c.rest._client = httpx.AsyncClient(transport=httpx.MockTransport(failing))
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


def test_helpers():
    assert is_fund("KODEX 200") and is_fund("TIGER 미국S&P500") and is_fund("신한 레버리지 WTI원유 선물 ETN")
    assert not is_fund("삼성전자") and not is_fund("SK하이닉스")
    assert parse_number("--30000") == -30000 and parse_number("+-5") == -5 and parse_number("++7") == 7
    assert align_index_scale(IndexNow(2600, 1), [250000.0, 260000.0]) == [2500.0, 2600.0]
    assert align_index_scale(IndexNow(2600, 1), [2500.0]) == [2500.0]
    assert session_label(datetime(2026, 12, 21, 8, 59, tzinfo=KST)) == "pre"
    assert session_label(datetime(2026, 12, 21, 15, 31, tzinfo=KST)) == "closed"
