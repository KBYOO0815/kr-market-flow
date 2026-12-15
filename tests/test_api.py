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


def test_not_ready_is_503_with_reason():
    state = State()
    state.agg = FlowAggregator({"T": ["A"]}, datetime(2026, 12, 15, 9, 30, tzinfo=KST))
    state.clock = lambda: datetime(2026, 12, 15, 9, 40, tzinfo=KST)
    with TestClient(create_app(settings(), state, start_source=False)) as client:
        res = client.get("/api/themes")
        assert res.status_code == 503
        assert "10:30" in res.json()["detail"]


def test_kiwoom_without_keys_reports_status():
    with TestClient(create_app(settings("kiwoom"))) as client:
        assert client.get("/api/themes").status_code == 503
        assert "KIWOOM_APPKEY" in client.get("/api/health").json()["status"]
