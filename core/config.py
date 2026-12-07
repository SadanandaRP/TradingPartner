import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

EXPECTED_FYERS_REDIRECT = "http://127.0.0.1:8501/api/fyers/callback"

def validate_fyers_redirect_uri(value: str) -> None:
    """Validate the exact loopback OAuth callback; never allow a public host."""
    parsed = urlparse(value)
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1"
        or parsed.port != 8501 or parsed.path != "/api/fyers/callback"
        or parsed.username is not None or parsed.password is not None
        or parsed.query or parsed.fragment):
        raise RuntimeError(
            "FYERS_REDIRECT_URI must be exactly " + EXPECTED_FYERS_REDIRECT
        )

@dataclass(frozen=True)
class Settings:
    app_env: str = os.getenv("APP_ENV", "LOCAL_DEV_ONLY")
    host: str = os.getenv("APP_HOST", "127.0.0.1")
    port: int = int(os.getenv("APP_PORT", "8501"))
    database_path: str = os.getenv("DATABASE_PATH", "data/tradingpartner.db")
    paper_only: bool = os.getenv("PAPER_ONLY", "true").lower() == "true"
    fyers_redirect_uri: str = os.getenv("FYERS_REDIRECT_URI", EXPECTED_FYERS_REDIRECT)
    live_orders_enabled: bool = False

    def validate(self):
        if self.app_env != "LOCAL_DEV_ONLY" or not self.paper_only or self.live_orders_enabled:
            raise RuntimeError("LOCAL_DEV_ONLY / PAPER mode required")
        if self.host not in {"127.0.0.1", "localhost"}:
            raise RuntimeError("Loopback binding required")
        if self.port != 8501:
            raise RuntimeError("LOCAL_DEV_ONLY dashboard port must be 8501")
        validate_fyers_redirect_uri(self.fyers_redirect_uri)
        Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)

settings = Settings()
settings.validate()
