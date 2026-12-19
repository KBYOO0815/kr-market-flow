"""FastAPI 서버: GET /api/themes, GET /api/flow 와 web/ 정적 파일.

실행: python -m kmf  (127.0.0.1:8000, 루프백에만 바인딩)
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import datetime
from typing import Callable

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from .aggregator import KST, FlowAggregator, NotReady
from .config import Settings, load_settings

log = logging.getLogger(__name__)


class State:
    agg: FlowAggregator | None = None
    clock: Callable[[], datetime] = staticmethod(lambda: datetime.now(KST))
    status: str | None = "수집기 시작 중"  # None이면 집계기의 수신 상태를 쓴다
    flow = None  # snapshot()을 가진 거래대금 상위 분석기 (FlowCollector 또는 SyntheticFlow)
    flow_status: str | None = "수집기 시작 중"  # None이면 flow.snapshot()을 쓴다

    def describe(self) -> str:
        if self.status is not None or self.agg is None:
            return self.status or "수집기 시작 중"
        return self.agg.status()


async def _start_kiwoom(settings: Settings, state: State, stop: asyncio.Event) -> None:
    from .flow_collector import FlowCollector
    from .kiwoom import KiwoomRest

    if not settings.appkey or not settings.secretkey:
        state.status = state.flow_status = "KIWOOM_APPKEY / KIWOOM_SECRETKEY가 설정되지 않았습니다"
        return
    # 토큰과 호출 간격을 공유하도록 REST 클라이언트 하나를 두 수집기가 함께 쓴다.
    rest = KiwoomRest(settings.rest_base, settings.appkey, settings.secretkey)
    flow = FlowCollector(rest, settings.flow_top_n, settings.include_funds)
    try:
        await asyncio.gather(_run_theme_stream(settings, state, rest, stop), _run_flow(state, flow, stop))
    finally:
        await rest.aclose()


async def _run_flow(state: State, flow, stop: asyncio.Event) -> None:
    state.flow, state.flow_status = flow, None
    try:
        await flow.run(stop)
    except Exception as e:
        state.flow_status = f"수집기 오류: {type(e).__name__}"
        log.error("flow 수집기 중단 type=%s", type(e).__name__)


async def _run_theme_stream(settings: Settings, state: State, rest, stop: asyncio.Event) -> None:
    from .kiwoom import load_themes
    from .realtime import run_stream

    try:
        themes, changes = await load_themes(rest, settings.theme_limit, settings.max_items)
        if not themes:
            state.status = "테마를 불러오지 못했습니다"
            return
        loaded_at = datetime.now(KST)
        agg = FlowAggregator(themes, loaded_at.date(), settings.amount_unit_won)
        for code, change in changes.items():
            agg.seed_change(code, change, loaded_at)
        state.agg = agg
        state.status = None  # 이후 상태는 집계기의 수신 상태를 따른다
        await run_stream(settings.ws_url, rest, agg, stop)
    except Exception as e:
        state.status = f"수집기 오류: {type(e).__name__}"
        log.error("수집기 중단 type=%s", type(e).__name__)
    finally:
        if state.agg is not None:
            state.agg.feed_down(datetime.now(KST))


def create_app(settings: Settings | None = None, state: State | None = None, start_source: bool = True) -> FastAPI:
    settings = settings or load_settings()
    state = state or State()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        stop = asyncio.Event()
        task = None
        if start_source and settings.source == "kiwoom":
            task = asyncio.create_task(_start_kiwoom(settings, state, stop))
        elif start_source:
            from .synthetic import SyntheticClock, SyntheticFeed

            from .synthetic_flow import SyntheticFlow

            feed = SyntheticFeed(SyntheticClock())
            state.agg, state.clock, state.status = feed.agg, feed.clock, None
            state.flow, state.flow_status = SyntheticFlow(feed.clock), None
            task = asyncio.create_task(feed.run(stop))
        yield
        stop.set()
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    app = FastAPI(title="KR Market Flow", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.kmf = state

    @app.get("/api/themes")
    def themes():
        if state.agg is None or state.status is not None:  # 시작 전이거나 수집기가 멈춤
            return JSONResponse({"detail": state.describe()}, status_code=503, headers={"Cache-Control": "no-store"})
        try:
            body = state.agg.snapshot(state.clock())
        except NotReady as e:
            return JSONResponse({"detail": str(e)}, status_code=503, headers={"Cache-Control": "no-store"})
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    @app.get("/api/flow")
    def flow():
        """거래대금 상위 종목의 테마별 돈의 흐름·수급 주체·60일 흐름·지수 대비 강도."""
        if state.flow is None or state.flow_status is not None:
            detail = state.flow_status or "수집기 시작 중"
            return JSONResponse({"detail": detail}, status_code=503, headers={"Cache-Control": "no-store"})
        try:
            body = state.flow.snapshot()
        except NotReady as e:
            return JSONResponse({"detail": str(e)}, status_code=503, headers={"Cache-Control": "no-store"})
        return JSONResponse(body, headers={"Cache-Control": "no-store"})

    @app.get("/api/health")
    def health():
        return {"source": settings.source, "status": state.describe(),
                "flowStatus": state.flow_status or ("수집 중" if state.flow else "수집기 시작 중")}

    if settings.web_dir.is_dir():
        app.mount("/", StaticFiles(directory=settings.web_dir, html=True), name="web")
    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    uvicorn.run(create_app(), host="127.0.0.1", port=8000, log_level="info")
