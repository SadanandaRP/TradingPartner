from datetime import datetime
from zoneinfo import ZoneInfo
import services.fyers_connection as connection

IST=ZoneInfo("Asia/Kolkata")

def test_fyers_token_expiry_is_next_0630_ist_boundary():
    before=datetime(2026,12,5,6,29,tzinfo=IST)
    after=datetime(2026,12,5,6,31,tzinfo=IST)
    assert connection._next_token_expiry(before)==datetime(2026,12,5,6,30,tzinfo=IST)
    assert connection._next_token_expiry(after)==datetime(2026,12,6,6,30,tzinfo=IST)

def test_expired_fyers_token_is_removed_from_read_only_client(monkeypatch):
    monkeypatch.setattr(connection,"_access_token","test-token")
    monkeypatch.setattr(connection,"_fyers_client",object())
    monkeypatch.setattr(connection,"_connected_at",123.0)
    monkeypatch.setattr(connection,"_token_expires_at",datetime(2026,12,5,6,30,tzinfo=IST))
    expired=connection._expire_token_if_needed(datetime(2026,12,5,6,31,tzinfo=IST))
    assert expired is True
    assert connection.get_fyers_client() is None
    status=connection.fyers_status()
    assert status["connected"] is False
    assert status["token_expires_at"] is None


def test_monotonic_deadline_expires_token_even_if_wall_clock_moves_back(monkeypatch):
    monkeypatch.setattr(connection,"_access_token","test-token")
    monkeypatch.setattr(connection,"_fyers_client",object())
    monkeypatch.setattr(connection,"_connected_at",123.0)
    monkeypatch.setattr(connection,"_token_expires_at",datetime(2026,12,5,6,30,tzinfo=IST))
    monkeypatch.setattr(connection,"_token_expiry_monotonic",500.0)
    expired=connection._expire_token_if_needed(
        datetime(2026,12,5,6,0,tzinfo=IST),monotonic_now=501.0)
    assert expired is True
    assert connection.get_fyers_client() is None
