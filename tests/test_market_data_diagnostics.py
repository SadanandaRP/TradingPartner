from services import market_data


class EmptyQuoteClient:
    def quotes(self, payload):
        return {"s": "ok", "d": []}


def test_missing_fyers_symbol_has_measured_response_age(monkeypatch):
    monkeypatch.setattr(market_data, "get_fyers_client", lambda: EmptyQuoteClient())

    rows = market_data.fetch_live_quotes(["RELIANCE"])

    assert len(rows) == 1
    row = rows[0]
    assert row["quality_reasons"] == ["SYMBOL_MISSING_FROM_FYERS_RESPONSE"]
    assert row["snapshot_received_at"] is not None
    assert row["snapshot_age_seconds"] is not None
    assert 0 <= row["snapshot_age_seconds"] < 1
    assert row["quote_valid"] is False
    assert row["entry_eligible"] is False


def test_quote_age_uses_explicit_clock_for_deterministic_diagnostics():
    assert market_data.quote_age_seconds(1_000, now=1_002.5) == 2.5


def test_quote_age_preserves_sub_millisecond_precision():
    assert market_data.quote_age_seconds(1_000, now=1_000.0004) == 0.0004


def test_negative_market_volume_invalidates_quote_not_only_entry_eligibility():
    result=market_data.validate_quote(bid=100,ask=100.02,ltp=100.01,volume=-1,
        timestamp=1_000,now=1_000)
    assert result["quote_valid"] is False
    assert result["entry_eligible"] is False
    assert "INVALID_VOLUME" in result["quality_reasons"]
