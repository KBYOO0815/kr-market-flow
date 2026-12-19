import asyncio

import httpx

from kmf import kiwoom
from kmf.kiwoom import KiwoomRest, load_themes, parse_number

kiwoom.PAGE_DELAY = 0
kiwoom.MIN_INTERVAL = 0


def fake_server():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content)
        api = request.headers.get("api-id")
        calls.append((request.url.path, api, request.headers.get("next-key"), body))
        if request.url.path == "/oauth2/token":
            return httpx.Response(200, json={"return_code": 0, "token": "t", "token_type": "bearer",
                                             "expires_dt": "20991231235959"})
        assert request.headers["authorization"] == "Bearer t"
        if api == "ka90001":
            if request.headers.get("next-key") == "p2":
                return httpx.Response(200, json={"return_code": 0, "thema_grp": [
                    {"thema_grp_cd": "300", "thema_nm": "로봇"}]})
            return httpx.Response(200, headers={"cont-yn": "Y", "next-key": "p2"}, json={"return_code": 0, "thema_grp": [
                {"thema_grp_cd": "100", "thema_nm": "반도체"}, {"thema_grp_cd": "200", "thema_nm": "반도체"}]})
        if api == "ka90002":
            stocks = {"100": ["000001", "000002"], "200": ["000002"], "300": ["000003", "000004", "000005"]}
            return httpx.Response(200, json={"return_code": 0, "thema_comp_stk": [
                {"stk_cd": c, "flu_rt": "+1.25"} for c in stocks[body["thema_grp_cd"]]]})
        return httpx.Response(404)

    return calls, handler


def test_load_themes_paging_dedupe_names_and_item_cap():
    calls, handler = fake_server()

    async def go():
        rest = KiwoomRest("https://mock", "k", "s", httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        return await load_themes(rest, theme_limit=10, max_items=4)

    themes, changes = asyncio.run(go())
    # 로봇(종목 3개)은 고유 종목 상한 4를 넘으므로 빠진다.
    assert themes == {"반도체": ["000001", "000002"], "반도체 (200)": ["000002"]}
    assert changes == {"000001": 1.25, "000002": 1.25}
    assert sum(1 for c in calls if c[0] == "/oauth2/token") == 1


def test_rate_limit_code_retries():
    state = {"n": 0}

    def handler(request):
        if request.url.path == "/oauth2/token":
            return httpx.Response(200, json={"return_code": 0, "token": "t", "expires_dt": "20991231235959"})
        state["n"] += 1
        if state["n"] == 1:
            return httpx.Response(200, json={"return_code": 1700, "return_msg": "한도"})
        return httpx.Response(200, json={"return_code": 0, "thema_comp_stk": [{"stk_cd": "A000001", "flu_rt": "-0.5"}]})

    async def go():
        kiwoom_sleep = asyncio.sleep

        async def fast(_):
            await kiwoom_sleep(0)

        kiwoom.asyncio.sleep = fast
        try:
            rest = KiwoomRest("https://mock", "k", "s", httpx.AsyncClient(transport=httpx.MockTransport(handler)))
            return await rest.theme_stocks("1")
        finally:
            kiwoom.asyncio.sleep = kiwoom_sleep

    assert asyncio.run(go()) == [{"code": "000001", "change": -0.5}]


def test_parse_number():
    assert parse_number("+1,234.5") == 1234.5
    assert parse_number("-0.42") == -0.42
    assert parse_number("") is None
    assert parse_number("abc") is None
