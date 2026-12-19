"""거래대금 상위 종목의 테마별 돈의 흐름과 수급 주체 분석.

키움 호출 없이 숫자만으로 계산한다(수집은 flow_collector.py). 금액은 모두 억원.
- 당일: 거래대금, 등락률, 외국인·기관·기타법인·프로그램 순매수(장중 잠정), 개인(추정), 외국계 거래원
- 최근 60거래일: 수익률, 60일 범위 내 위치, 이동평균 이격, 투자자별 누적 순매수
- 지수 대비: 소속 시장(코스피·코스닥) 지수보다 강한지
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

KOSPI, KOSDAQ = "KOSPI", "KOSDAQ"
INVESTORS = ("foreign", "institution", "individual")
INVESTOR_NAMES = {"foreign": "외국인", "institution": "기관", "individual": "개인", "program": "프로그램"}


# ---------- 입력 ----------

@dataclass
class StockNow:
    code: str
    name: str
    market: str  # KOSPI / KOSDAQ
    rank: int
    price: float  # 원
    change: float  # 전일 대비 %
    amount_m: float  # 당일 거래대금, 백만원


@dataclass
class DailyBar:
    date: str  # YYYYMMDD
    close: float
    high: float
    low: float


@dataclass
class InvestorDay:
    date: str
    individual_m: float
    foreign_m: float
    institution_m: float


@dataclass
class IntradayFlow:
    """장중 잠정 순매수(백만원). 키움이 주지 않은 값은 None."""

    foreign_m: float | None = None
    institution_m: float | None = None
    other_corp_m: float | None = None
    program_m: float | None = None


@dataclass
class Broker:
    name: str
    qty: float  # 주


@dataclass
class Brokers:
    buy: list[Broker] = field(default_factory=list)
    sell: list[Broker] = field(default_factory=list)
    foreign_buy_qty: float | None = None  # 외국계 매수 추정합(주)
    foreign_sell_qty: float | None = None


@dataclass
class IndexNow:
    value: float
    change: float  # %


@dataclass
class MarketInput:
    as_of: datetime
    stocks: list[StockNow]
    themes: dict[str, list[str]]  # 종목코드 -> 테마 이름들
    intraday: dict[str, IntradayFlow] = field(default_factory=dict)
    brokers: dict[str, Brokers] = field(default_factory=dict)
    daily: dict[str, list[DailyBar]] = field(default_factory=dict)  # 오늘 이전 일봉, 과거→최근
    investors: dict[str, list[InvestorDay]] = field(default_factory=dict)  # 오늘 이전, 과거→최근
    index_now: dict[str, IndexNow] = field(default_factory=dict)
    index_daily: dict[str, list[float]] = field(default_factory=dict)  # 오늘 이전 종가, 과거→최근


# ---------- 계산 ----------

def eok(million: float | None) -> float | None:
    return None if million is None else round(million / 100, 1)


def pct(a: float, b: float) -> float | None:
    return None if not b else round((a / b - 1) * 100, 2)


def _avg(values) -> float | None:
    values = [v for v in values if v is not None]
    return round(sum(values) / len(values), 2) if values else None


def _sum(values) -> float | None:
    values = [v for v in values if v is not None]
    return round(sum(values), 1) if values else None


def trend(price: float, bars: list[DailyBar], window: int = 60) -> dict | None:
    """오늘 현재가와 직전 window거래일 일봉으로 본 흐름."""
    bars = [b for b in bars if b.close > 0][-window:]
    if len(bars) < 5 or price <= 0:
        return None
    closes = [b.close for b in bars]
    full = len(bars) >= window  # 기간이 모자라면 60일 지표는 계산하지 않는다

    def ret(n):
        """n거래일 전 종가 대비 수익률. 일봉이 n개 미만이면 None."""
        return pct(price, closes[-n]) if len(closes) >= n else None

    def ma(n):
        if len(closes) < n - 1:
            return None
        sample = closes[-(n - 1):] + [price]
        return sum(sample) / len(sample)

    ma20, ma60 = ma(20), ma(window)
    if not (ma20 and ma60):
        label = None  # 이동평균을 낼 만큼 일봉이 없으면 판정하지 않는다
    elif price > ma20 > ma60:
        label = "상승"
    elif price < ma20 < ma60:
        label = "하락"
    else:
        label = "횡보"
    position = None
    if full:
        high = max(max(b.high for b in bars), price)
        low = min(min(b.low for b in bars if b.low > 0), price)
        position = round((price - low) / (high - low), 2) if high > low else None  # 0=기간 최저, 1=최고
    return {
        "days": len(bars),
        "return5": ret(5),
        "return20": ret(20),
        "return60": ret(window),
        "position": position,
        "ma20Gap": pct(price, ma20) if ma20 else None,
        "ma60Gap": pct(price, ma60) if ma60 else None,
        "label": label,
    }


def investor_sums(days: list[InvestorDay], windows=(5, 20, 60)) -> dict | None:
    """최근 n거래일 투자자별 순매수 합(억원)과 매수·매도 주체."""
    if not days:
        return None
    out = {}
    for n in windows:
        if len(days) < n:
            out[f"d{n}"] = None  # 기간이 모자라면 합계를 내지 않는다
            continue
        sample = days[-n:]
        sums = {
            "foreign": eok(sum(d.foreign_m for d in sample)),
            "institution": eok(sum(d.institution_m for d in sample)),
            "individual": eok(sum(d.individual_m for d in sample)),
        }
        out[f"d{n}"] = {**sums, **leaders(sums)}
    out["days"] = len(days[-max(windows):])
    return out


def leaders(flows: dict[str, float | None]) -> dict:
    """순매수가 가장 큰 주체(buyer)와 순매도가 가장 큰 주체(seller). 없으면 None."""
    known = {k: v for k, v in flows.items() if v is not None}
    buyer = max(known, key=known.get, default=None)
    seller = min(known, key=known.get, default=None)
    return {
        "buyer": INVESTOR_NAMES.get(buyer) if buyer and known[buyer] > 0 else None,
        "seller": INVESTOR_NAMES.get(seller) if seller and known[seller] < 0 else None,
    }


def today_flow(stock: StockNow, flow: IntradayFlow | None, brokers: Brokers | None) -> dict:
    flow = flow or IntradayFlow()
    foreign, inst, other = flow.foreign_m, flow.institution_m, flow.other_corp_m
    # 장중 개인 순매수는 키움이 주지 않는다. 나머지 주체 순매수의 반대로 추정한다.
    individual = -(foreign + inst + other) if None not in (foreign, inst, other) else None
    out = {
        "foreign": eok(foreign),
        "institution": eok(inst),
        "individual": eok(individual),
        "program": eok(flow.program_m),
    }
    out.update(leaders({k: out[k] for k in INVESTORS}))
    out["foreignBroker"] = None
    if brokers and brokers.foreign_buy_qty is not None and brokers.foreign_sell_qty is not None:
        net = abs(brokers.foreign_buy_qty) - abs(brokers.foreign_sell_qty)
        out["foreignBroker"] = round(net * stock.price / 1e8, 1)
    return out


def broker_view(b: Brokers | None) -> dict | None:
    if b is None:
        return None
    return {
        "buy": [{"name": x.name, "qty": int(abs(x.qty))} for x in b.buy[:5]],
        "sell": [{"name": x.name, "qty": int(abs(x.qty))} for x in b.sell[:5]],
    }


def index_view(now: IndexNow | None, closes: list[float]) -> dict | None:
    if now is None:
        return None
    closes = [c for c in closes if c > 0][-60:]
    return {
        "value": round(now.value, 2),
        "change": round(now.change, 2),
        "return20": pct(now.value, closes[-20]) if len(closes) >= 20 else None,
        "return60": pct(now.value, closes[-60]) if len(closes) >= 60 else None,
    }


def strength(stock_change: float, stock_trend: dict | None, index: dict | None) -> dict | None:
    """지수 대비 초과 수익률(%p). today>0 이면 오늘 지수보다 강하다."""
    if index is None:
        return None
    today = round(stock_change - index["change"], 2)
    d20 = d60 = None
    if stock_trend:
        if stock_trend["return20"] is not None and index["return20"] is not None:
            d20 = round(stock_trend["return20"] - index["return20"], 2)
        if stock_trend["return60"] is not None and index["return60"] is not None:
            d60 = round(stock_trend["return60"] - index["return60"], 2)
    return {"today": today, "d20": d20, "d60": d60, "stronger": today > 0}


def build(inp: MarketInput) -> dict:
    indexes = {m: index_view(inp.index_now.get(m), inp.index_daily.get(m, [])) for m in (KOSPI, KOSDAQ)}
    total = sum(s.amount_m for s in inp.stocks) or 1
    stocks = []
    for s in sorted(inp.stocks, key=lambda x: -x.amount_m):
        tr = trend(s.price, inp.daily.get(s.code, []))
        stocks.append({
            "code": s.code,
            "name": s.name,
            "market": s.market,
            "rank": s.rank,
            "price": s.price,
            "change": round(s.change, 2),
            "amount": eok(s.amount_m),
            "share": round(s.amount_m / total * 100, 2),
            "themes": inp.themes.get(s.code, []),
            "today": today_flow(s, inp.intraday.get(s.code), inp.brokers.get(s.code)),
            "brokers": broker_view(inp.brokers.get(s.code)),
            "trend": tr,
            "investors": investor_sums(inp.investors.get(s.code, [])),
            "vsIndex": strength(s.change, tr, indexes.get(s.market)),
        })
    by_code = {s["code"]: s for s in stocks}
    members: dict[str, list[str]] = {}
    for s in stocks:
        for name in s["themes"]:
            members.setdefault(name, []).append(s["code"])
    themes = []
    for name, codes in members.items():
        rows = [by_code[c] for c in codes]
        amount = sum(r["amount"] for r in rows)
        flows = {k: _sum(r["today"][k] for r in rows) for k in (*INVESTORS, "program", "foreignBroker")}
        flows.update(leaders({k: flows[k] for k in INVESTORS}))
        # 60일치가 모두 있는 종목만 더한다. count는 합계에 들어간 종목 수.
        full60 = [r["investors"]["d60"] for r in rows if (r["investors"] or {}).get("d60")]
        flow60 = {k: _sum(d[k] for d in full60) for k in INVESTORS}
        flow60.update(leaders(flow60))
        flow60["count"] = len(full60)
        returns60 = [r["trend"]["return60"] for r in rows if r["trend"] and r["trend"]["return60"] is not None]
        weighted = sum(r["change"] * r["amount"] for r in rows) / amount if amount else None
        themes.append({
            "name": name,
            "count": len(rows),
            "codes": [r["code"] for r in sorted(rows, key=lambda r: -r["amount"])],
            "amount": round(amount, 1),
            "share": round(sum(r["share"] for r in rows), 2),
            "change": _avg(r["change"] for r in rows),
            "weightedChange": round(weighted, 2) if weighted is not None else None,
            "today": flows,
            "flow60": flow60,
            "return60": _avg(returns60),
            "return60Count": len(returns60),
            "vsIndexToday": _avg((r["vsIndex"] or {}).get("today") for r in rows),
            "strongerCount": sum(1 for r in rows if (r["vsIndex"] or {}).get("stronger")),
        })
    themes.sort(key=lambda t: (-t["amount"], t["name"]))
    return {
        "asOf": inp.as_of.isoformat(),
        "index": {"KOSPI": indexes[KOSPI], "KOSDAQ": indexes[KOSDAQ]},
        "totalAmount": eok(sum(s.amount_m for s in inp.stocks)),
        "stocks": stocks,
        "themes": themes,
    }
