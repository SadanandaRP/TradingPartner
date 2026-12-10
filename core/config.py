import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from dotenv import dotenv_values

EXPECTED_FYERS_REDIRECT = "http://127.0.0.1:8501/api/fyers/callback"
DEFAULT_STOCK_UNIVERSE_SIZE = 50


def configured_stock_universe_size(env_file: str | Path | None = None, *, environ=None):
    """Read STOCK_UNIVERSE_SIZE from the project .env before inherited OS values.

    The local .env is the operator-controlled source for the stock universe.
    Other application settings retain the normal process-environment precedence.
    """
    project_env = Path(env_file) if env_file is not None else Path(__file__).resolve().parents[1] / ".env"
    local_value = dotenv_values(project_env).get("STOCK_UNIVERSE_SIZE")
    if local_value is not None and str(local_value).strip():
        return local_value

    process_environment = os.environ if environ is None else environ
    return process_environment.get("STOCK_UNIVERSE_SIZE")


def resolve_stock_universe_size(raw_value: str | int | None, *, available_count: int | None = None) -> int:
    """Parse the single configured equity-universe size and enforce its roster bounds."""
    raw = str(DEFAULT_STOCK_UNIVERSE_SIZE if raw_value is None or not str(raw_value).strip() else raw_value).strip()
    try:
        size = int(raw)
    except (TypeError, ValueError):
        upper = f" and {available_count}" if available_count is not None else ""
        raise RuntimeError(f"STOCK_UNIVERSE_SIZE must be a whole number between 1{upper}.") from None
    if str(size) != raw or size < 1 or (available_count is not None and size > available_count):
        upper = f" and {available_count}" if available_count is not None else ""
        raise RuntimeError(
            f"STOCK_UNIVERSE_SIZE must be between 1{upper}; received {raw!r}."
        )
    return size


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
    stock_universe_size: int = resolve_stock_universe_size(configured_stock_universe_size())
    live_orders_enabled: bool = False
    # Shared provider and socket resource budgets; used by enforcement and sizing.
    fyers_rest_max_requests_per_minute: int = int(os.getenv("FYERS_REST_MAX_REQUESTS_PER_MINUTE", "12"))
    fyers_rest_max_requests_per_second: int = int(os.getenv("FYERS_REST_MAX_REQUESTS_PER_SECOND", "4"))
    socket_queue_events_per_symbol_cpu: int = int(os.getenv("SOCKET_QUEUE_EVENTS_PER_SYMBOL_CPU", "50"))
    socket_queue_min_capacity: int = int(os.getenv("SOCKET_QUEUE_MIN_CAPACITY", "20000"))

    def validate_stock_universe_size(self, available_count: int) -> int:
        """Validate the central setting against the maintained instrument roster."""
        return resolve_stock_universe_size(self.stock_universe_size, available_count=available_count)

    def validate(self):
        if self.app_env != "LOCAL_DEV_ONLY" or not self.paper_only or self.live_orders_enabled:
            raise RuntimeError("LOCAL_DEV_ONLY / PAPER mode required")
        if self.host not in {"127.0.0.1", "localhost"}:
            raise RuntimeError("Loopback binding required")
        if self.port != 8501:
            raise RuntimeError("LOCAL_DEV_ONLY dashboard port must be 8501")
        validate_fyers_redirect_uri(self.fyers_redirect_uri)
        resolve_stock_universe_size(self.stock_universe_size)
        for name in ("fyers_rest_max_requests_per_minute", "fyers_rest_max_requests_per_second",
                     "socket_queue_events_per_symbol_cpu", "socket_queue_min_capacity"):
            value = getattr(self, name)
            if isinstance(value, bool) or value < 1:
                raise RuntimeError(f"{name.upper()} must be a positive integer.")
        Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)


settings = Settings()
settings.validate()
