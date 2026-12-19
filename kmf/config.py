"""환경 변수 설정. 키와 시크릿은 서버의 .env 또는 환경 변수로만 넣는다."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _bool(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "y"}


@dataclass(frozen=True)
class Settings:
    source: str  # "kiwoom" 또는 "synthetic"
    appkey: str
    secretkey: str
    mock: bool
    theme_limit: int
    max_items: int
    amount_unit_won: float
    web_dir: Path
    flow_top_n: int = 100
    include_funds: bool = False

    @property
    def rest_base(self) -> str:
        return "https://mockapi.kiwoom.com" if self.mock else "https://api.kiwoom.com"

    @property
    def ws_url(self) -> str:
        host = "mockapi.kiwoom.com" if self.mock else "api.kiwoom.com"
        return f"wss://{host}:10000/api/dostk/websocket"


def load_env_file(path: Path) -> None:
    """간단한 KEY=VALUE 형식의 .env를 읽는다. 이미 설정된 환경 변수는 덮어쓰지 않는다."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def load_settings() -> Settings:
    root = Path(__file__).resolve().parent.parent
    load_env_file(root / ".env")
    env = os.environ
    return Settings(
        source=env.get("KMF_SOURCE", "synthetic"),
        appkey=env.get("KIWOOM_APPKEY", ""),
        secretkey=env.get("KIWOOM_SECRETKEY", ""),
        mock=_bool(env.get("KIWOOM_MOCK")),
        theme_limit=int(env.get("KMF_THEME_LIMIT", "30")),
        max_items=int(env.get("KMF_MAX_ITEMS", "300")),
        # 실시간 0B 누적거래대금(FID 14)의 단위. 공식 명세(kiwoom_api_spec.json)상 백만원.
        amount_unit_won=float(env.get("KMF_AMOUNT_UNIT_WON", "1000000")),
        web_dir=Path(env.get("KMF_WEB_DIR", str(root / "web"))),
        flow_top_n=int(env.get("KMF_FLOW_TOP_N", "100")),
        include_funds=_bool(env.get("KMF_INCLUDE_FUNDS")),
    )
