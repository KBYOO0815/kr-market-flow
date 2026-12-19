from datetime import datetime
from pathlib import Path

from fastapi.testclient import TestClient

from kmf.aggregator import KST, FlowAggregator
from kmf.app import State, create_app
from kmf.config import Settings


def settings(source="synthetic"):
    return Settings(source=source, appkey="", secretkey="", mock=True, theme_limit=5, max_items=50,
                    amount_unit_won=1, web_dir=Path("does-not-exist"))


def valid_for_frontend(d):
    """web/flow.js poll()의 검증과 같은 조건."""
    return (isinstance(d["asOf"], str) and d["themes"] and all(
        isinstance(t["name"], str) and isinstance(t["change"], (int, float)) and len(t["amounts"]) == 12
        and all(isinstance(v, (int, float)) and v >= 0 for v in t["amounts"]) for t in d["themes"])
        and len({t["name"] for t in d["themes"]}) == len(d["themes"]))


def test_synthetic_source_serves_valid_payload():
    with TestClient(create_app(settings())) as client:
        res = client.get("/api/themes")
        assert res.status_code == 200
        assert res.headers["cache-control"] == "no-store"
        assert valid_for_frontend(res.json())


def kiwoom_state(up_at=None, clock=(10, 0)):
    state = State()
    state.agg = FlowAggregator({"T": ["A"]}, datetime(2026, 12, 15).date())
    if up_at:
        state.agg.feed_up(datetime(2026, 12, 15, *up_at, tzinfo=KST))
    state.status = None
    state.clock = lambda: datetime(2026, 12, 15, *clock, tzinfo=KST)
    return state


def test_not_ready_is_503_with_reason():
    with TestClient(create_app(settings(), kiwoom_state(up_at=(9, 30)), start_source=False)) as client:
        res = client.get("/api/themes")
        assert res.status_code == 503
        assert "10:30" in res.json()["detail"]


def test_unregistered_feed_is_503_not_zero_amounts():
    """Codex 리뷰 1: 등록 확인 전에는 '수집 중'도 아니고 0원 데이터도 아니다."""
    with TestClient(create_app(settings(), kiwoom_state(), start_source=False)) as client:
        res = client.get("/api/themes")
        assert res.status_code == 503
        assert "실시간 등록 확인" in res.json()["detail"]
        assert client.get("/api/health").json()["status"] == "실시간 등록 확인 대기 중"


def test_collector_error_is_503_even_with_covered_data():
    state = kiwoom_state(up_at=(9, 0))
    state.status = "수집기 오류: RuntimeError"
    with TestClient(create_app(settings(), state, start_source=False)) as client:
        res = client.get("/api/themes")
        assert res.status_code == 503
        assert res.json()["detail"] == "수집기 오류: RuntimeError"


def test_kiwoom_without_keys_reports_status():
    with TestClient(create_app(settings("kiwoom"))) as client:
        assert client.get("/api/themes").status_code == 503
        assert "KIWOOM_APPKEY" in client.get("/api/health").json()["status"]


def test_flow_synthetic_and_without_keys():
    with TestClient(create_app(settings())) as client:
        res = client.get("/api/flow")
        assert res.status_code == 200
        body = res.json()
        assert len(body["stocks"]) == 100 and body["themes"] and body["index"]["KOSPI"]
    with TestClient(create_app(settings("kiwoom"))) as client:
        res = client.get("/api/flow")
        assert res.status_code == 503 and "KIWOOM_APPKEY" in res.json()["detail"]
        assert "KIWOOM_APPKEY" in client.get("/api/health").json()["flowStatus"]
