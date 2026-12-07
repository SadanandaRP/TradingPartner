import pytest
from core.config import validate_fyers_redirect_uri

def test_fyers_callback_requires_exact_loopback_uri():
    validate_fyers_redirect_uri("http://127.0.0.1:8501/api/fyers/callback")
    for bad in (
        "https://127.0.0.1:8501/api/fyers/callback",
        "http://localhost:8501/api/fyers/callback",
        "http://127.0.0.1:8502/api/fyers/callback",
        "http://127.0.0.1:8501/callback",
        "http://example.com:8501/api/fyers/callback",
        "http://127.0.0.1:8501/api/fyers/callback?next=x",
    ):
        with pytest.raises(RuntimeError):
            validate_fyers_redirect_uri(bad)
