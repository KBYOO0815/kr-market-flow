import json
import math
from datetime import datetime

from kmf.aggregator import KST
from kmf.flow import (
    KOSDAQ, KOSPI, Broker, Brokers, DailyBar, IndexNow, IntradayFlow, InvestorDay, MarketInput, StockNow, build,
    investor_sums, leaders, strength, trend,
)
from kmf.synthetic_flow import market_input

NOW = datetime(2026, 12, 21, 10, 30, tzinfo=KST)


def bars(closes):
    return [DailyBar(f"2026{i:04d}", c, c * 1.01, c * 0.99) for i, c in enumerate(closes, start=101)]


def test_trend_returns_position_and_label():
    t = trend(120, bars([100 + i * 0.3 for i in range(60)]))
    assert t["days"] == 60
    assert t["return60"] == 20.0
    assert t["return5"] == round((120 / (100 + 55 * 0.3) - 1) * 100, 2)
    assert t["position"] == 1.0  # 현재가가 60일 최고
    assert t["label"] == "상승"
    down = trend(80, bars([100 - i * 0.2 for i in range(60)]))
    assert down["label"] == "하락" and down["position"] == 0.0


def test_trend_needs_enough_history():
    assert trend(100, bars([100] * 4)) is None
    short = trend(100, bars([90] * 10))
    assert short["return20"] is None and short["ma20Gap"] is None and short["return60"] is not None


def test_investor_sums_and_leaders_in_eok():
    days = [InvestorDay(f"d{i}", individual_m=-300, foreign_m=500, institution_m=-200) for i in range(60)]
    s = investor_sums(days)
    assert s["d5"] == {"foreign": 25.0, "institution": -10.0, "individual": -15.0, "buyer": "외국인", "seller": "개인"}
    assert s["d60"]["foreign"] == 300.0 and s["days"] == 60


def test_leaders_ignore_missing_and_zero():
    assert leaders({"foreign": None, "institution": 0, "individual": None}) == {"buyer": None, "seller": None}
    assert leaders({"foreign": -1, "institution": -5, "individual": 6}) == {"buyer": "개인", "seller": "기관"}


def test_strength_vs_index():
    s = strength(3.0, {"return20": 10.0, "return60": 5.0}, {"change": 1.0, "return20": 2.0, "return60": 8.0})
    assert s == {"today": 2.0, "d20": 8.0, "d60": -3.0, "stronger": True}
    assert strength(1.0, None, None) is None
    assert strength(-1.0, None, {"change": 0.5, "return20": None, "return60": None})["stronger"] is False


def sample_input():
    stocks = [
        StockNow("000001", "가", KOSPI, 1, 10000, 5.0, 30000),  # 300억
        StockNow("000002", "나", KOSDAQ, 2, 2000, -1.0, 10000),  # 100억
        StockNow("000003", "다", KOSPI, 3, 5000, 2.0, 10000),
    ]
    themes = {"000001": ["반도체", "HBM"], "000002": ["반도체"], "000003": []}
    intraday = {
        "000001": IntradayFlow(foreign_m=2000, institution_m=-500, other_corp_m=100, program_m=1500),
        "000002": IntradayFlow(foreign_m=-300, institution_m=None, other_corp_m=0, program_m=None),
    }
    brokers = {"000001": Brokers([Broker("A증권", 1000)], [Broker("B증권", -800)], 30000, 10000)}
    daily = {"000001": bars([8000 + 30 * i for i in range(60)]), "000002": bars([2500 - 5 * i for i in range(60)])}
    investors = {"000001": [InvestorDay(f"d{i}", -100, 150, -50) for i in range(60)]}
    index_now = {KOSPI: IndexNow(2600, 1.0), KOSDAQ: IndexNow(800, -2.0)}
    index_daily = {KOSPI: [2500.0] * 60, KOSDAQ: [850.0] * 60}
    return MarketInput(NOW, stocks, themes, intraday, brokers, daily, investors, index_now, index_daily)


def test_build_stock_today_flow_and_estimated_individual():
    out = build(sample_input())
    s1 = out["stocks"][0]
    assert s1["code"] == "000001" and s1["amount"] == 300.0 and s1["share"] == 60.0
    # 개인(추정) = -(외국인 + 기관 + 기타법인) = -(20 - 5 + 1) = -16억
    assert s1["today"] == {"foreign": 20.0, "institution": -5.0, "individual": -16.0, "program": 15.0,
                           "buyer": "외국인", "seller": "개인", "foreignBroker": 2.0}
    assert s1["brokers"] == {"buy": [{"name": "A증권", "qty": 1000}], "sell": [{"name": "B증권", "qty": 800}]}
    assert s1["vsIndex"]["today"] == 4.0 and s1["vsIndex"]["stronger"]
    assert s1["investors"]["d20"]["buyer"] == "외국인"
    s2 = next(s for s in out["stocks"] if s["code"] == "000002")
    assert s2["today"]["individual"] is None  # 기관 값이 없으면 개인을 추정하지 않는다
    assert s2["vsIndex"]["today"] == 1.0  # 코스닥 -2% 대비 -1%는 강하다
    assert s2["trend"]["label"] == "하락"


def test_build_theme_aggregation():
    out = build(sample_input())
    by_name = {t["name"]: t for t in out["themes"]}
    semi = by_name["반도체"]
    assert semi["count"] == 2 and semi["codes"] == ["000001", "000002"]
    assert semi["amount"] == 400.0 and semi["share"] == 80.0
    assert semi["change"] == 2.0 and semi["weightedChange"] == 3.5
    assert semi["today"]["foreign"] == 17.0 and semi["today"]["institution"] == -5.0
    assert semi["today"]["program"] == 15.0
    assert semi["strongerCount"] == 2
    assert out["themes"][0]["name"] == "반도체"  # 거래대금 순
    assert "HBM" in by_name and by_name["HBM"]["count"] == 1
    assert out["index"]["KOSPI"] == {"value": 2600, "change": 1.0, "return20": 4.0, "return60": 4.0}
    assert out["totalAmount"] == 500.0


def test_output_is_strict_json():
    body = build(market_input(NOW))
    text = json.dumps(body, allow_nan=False)
    assert len(body["stocks"]) == 100 and body["themes"]
    for t in body["themes"]:
        assert t["count"] == len(t["codes"])
    assert all(not isinstance(v, float) or math.isfinite(v) for v in json.loads(text)["index"]["KOSPI"].values())
