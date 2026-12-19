"""키움 REST API 조회 클라이언트 (토큰, ka90001 테마그룹, ka90002 테마구성종목).

주문 기능은 없다. 응답 원본과 토큰은 로그에 남기지 않는다.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta

import httpx

from .aggregator import KST

log = logging.getLogger(__name__)

THEME_PATH = "/api/dostk/thme"
RATE_LIMIT_CODES = {1700, 1701, 1702}
AUTH_EXPIRED_CODES = {8005, 8031, 8103}
PAGE_DELAY = 0.2
MAX_PAGES = 10
MIN_INTERVAL = 0.25  # REST 호출 사이 최소 간격(초)


class KiwoomError(Exception):
    def __init__(self, code: int, message: str):
        super().__init__(f"키움 오류 {code}: {message}")
        self.code = code


def parse_number(value) -> float | None:
    """'+1.23', '-500', ' 1,234' 같은 키움 문자열을 숫자로 바꾼다. 비어 있으면 None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    # 키움 응답에는 '--30000'처럼 부호가 겹쳐 오는 값이 있다. 앞쪽 부호에 '-'가 있으면 음수로 본다.
    body = text.lstrip("+-")
    negative = "-" in text[: len(text) - len(body)]
    if not body:
        return None
    try:
        number = float(body)
    except ValueError:
        return None
    return -number if negative else number


class KiwoomRest:
    def __init__(self, base_url: str, appkey: str, secretkey: str, client: httpx.AsyncClient | None = None):
        self.base_url = base_url
        self._appkey = appkey
        self._secretkey = secretkey
        self._client = client or httpx.AsyncClient(timeout=10)
        self._token: str | None = None
        self._expires: datetime | None = None
        self.min_interval = MIN_INTERVAL
        self._next_call = 0.0

    async def aclose(self) -> None:
        await self._client.aclose()

    async def token(self, force: bool = False) -> str:
        now = datetime.now(KST)
        if not force and self._token and self._expires and now < self._expires - timedelta(minutes=5):
            return self._token
        res = await self._client.post(
            self.base_url + "/oauth2/token",
            json={"grant_type": "client_credentials", "appkey": self._appkey, "secretkey": self._secretkey},
            headers={"Content-Type": "application/json;charset=UTF-8"},
        )
        res.raise_for_status()
        body = res.json()
        _check(body)
        self._token = body["token"]
        try:
            self._expires = datetime.strptime(body["expires_dt"], "%Y%m%d%H%M%S").replace(tzinfo=KST)
        except (KeyError, ValueError):
            self._expires = now + timedelta(hours=1)
        log.info("토큰 발급 완료 (만료 %s)", self._expires.strftime("%m-%d %H:%M"))
        return self._token

    async def request(self, api_id: str, path: str, body: dict, list_key: str, limit: int | None = None) -> list[dict]:
        """연속조회(cont-yn/next-key)를 따라가며 list_key 배열을 모은다. limit개가 모이면 멈춘다."""
        rows: list[dict] = []
        cont_yn, next_key = "N", ""
        for page in range(MAX_PAGES):
            data, headers = await self._post(api_id, path, body, cont_yn, next_key)
            rows.extend(r for r in (data.get(list_key) or []) if isinstance(r, dict))
            if limit is not None and len(rows) >= limit:
                return rows[:limit]
            if headers.get("cont-yn") != "Y" or not headers.get("next-key"):
                break
            cont_yn, next_key = "Y", headers["next-key"]
            await asyncio.sleep(PAGE_DELAY)
        return rows

    async def call(self, api_id: str, path: str, body: dict) -> dict:
        """연속조회 없이 한 번 호출하고 응답 본문 전체를 돌려준다."""
        data, _ = await self._post(api_id, path, body, "N", "")
        return data

    async def _throttle(self) -> None:
        """호출 사이에 최소 간격을 둔다. 키움의 초당 호출 한도는 명세에 수치가 없어 보수적으로 잡는다."""
        loop = asyncio.get_running_loop()
        wait = self._next_call - loop.time()
        if wait > 0:
            await asyncio.sleep(wait)
        self._next_call = loop.time() + self.min_interval

    async def _post(self, api_id: str, path: str, body: dict, cont_yn: str, next_key: str):
        refreshed = False
        for attempt in range(5):
            await self._throttle()
            headers = {
                "Content-Type": "application/json;charset=UTF-8",
                "authorization": "Bearer " + await self.token(),
                "api-id": api_id,
                "cont-yn": cont_yn,
                "next-key": next_key,
            }
            res = await self._client.post(self.base_url + path, json=body, headers=headers)
            if res.status_code == 429:
                await asyncio.sleep(1 + attempt)
                continue
            res.raise_for_status()
            data = res.json()
            try:
                _check(data)
            except KiwoomError as e:
                if e.code in RATE_LIMIT_CODES:
                    await asyncio.sleep(1 + attempt)
                    continue
                if e.code in AUTH_EXPIRED_CODES and not refreshed:
                    refreshed = True
                    await self.token(force=True)
                    continue
                raise
            return data, res.headers
        raise KiwoomError(1700, f"{api_id} 요청 한도 초과가 계속됩니다")

    async def theme_groups(self, limit: int) -> list[dict]:
        """ka90001: 당일 등락률 상위 테마. [{code, name}]"""
        rows = await self.request(
            "ka90001",
            THEME_PATH,
            {"qry_tp": "0", "stk_cd": "", "date_tp": "1", "thema_nm": "", "flu_pl_amt_tp": "3", "stex_tp": "1"},
            "thema_grp",
        )
        out = []
        for row in rows:
            code, name = str(row.get("thema_grp_cd", "")).strip(), str(row.get("thema_nm", "")).strip()
            if code and name:
                out.append({"code": code, "name": name})
            if len(out) >= limit:
                break
        return out

    async def theme_stocks(self, theme_code: str) -> list[dict]:
        """ka90002: 테마 구성 종목. [{code, change}]"""
        rows = await self.request(
            "ka90002",
            THEME_PATH,
            {"date_tp": "1", "thema_grp_cd": theme_code, "stex_tp": "1"},
            "thema_comp_stk",
        )
        out = []
        for row in rows:
            code = str(row.get("stk_cd", "")).strip().lstrip("A")
            if code:
                out.append({"code": code, "change": parse_number(row.get("flu_rt"))})
        return out


def _check(body: dict) -> None:
    code = body.get("return_code", 0)
    try:
        code = int(code)
    except (TypeError, ValueError):
        code = -1
    if code != 0:
        raise KiwoomError(code, str(body.get("return_msg", "")))


async def load_themes(rest: KiwoomRest, theme_limit: int, max_items: int):
    """테마 이름 -> 종목코드 목록과 종목별 초기 등락률. 고유 종목 수를 max_items로 제한한다."""
    themes: dict[str, list[str]] = {}
    changes: dict[str, float] = {}
    seen: set[str] = set()
    for group in await rest.theme_groups(theme_limit):
        await asyncio.sleep(PAGE_DELAY)
        stocks = await rest.theme_stocks(group["code"])
        new = {s["code"] for s in stocks} - seen
        if not stocks or len(seen) + len(new) > max_items:
            continue
        name = group["name"] if group["name"] not in themes else f"{group['name']} ({group['code']})"
        themes[name] = [s["code"] for s in stocks]
        seen |= new
        for s in stocks:
            if s["change"] is not None:
                changes[s["code"]] = s["change"]
    log.info("테마 %d개, 종목 %d개 로드", len(themes), len(seen))
    return themes, changes
