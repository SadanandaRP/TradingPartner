import json
import pytest

from services.security_controls import evaluate_security_control


def _daily_master_payload():
    from services.market_data import WATCHLIST
    payload = {}
    for index in range(max(500 - len(WATCHLIST), 0)):
        ticker = f"NSE:EXTRA{index:04d}-EQ"
        payload[ticker] = {
            "symTicker": ticker, "exchange": 10, "segment": 10,
            "exInstType": 0, "tradeStatus": 1, "tickSize": "0.05",
            "exSeries": "EQ", "asmGsmVal": "", "upperPrice": "110",
            "lowerPrice": "90", "previousClose": "100",
            "isCasEligible": True,
        }
    for ticker in WATCHLIST.values():
        payload[ticker] = {
            "symTicker": ticker, "exchange": 10, "segment": 10,
            "exInstType": 0, "tradeStatus": 1, "tickSize": "0.05",
            "exSeries": "EQ", "asmGsmVal": "", "upperPrice": "110",
            "lowerPrice": "90", "previousClose": "100",
            "isCasEligible": True,
        }
    return payload


def test_fyers_daily_master_parser_retains_surveillance_and_circuit_controls():
    from services.scanner import _parse_fyers_json_master
    from services.market_data import WATCHLIST

    parsed = _parse_fyers_json_master(
        json.dumps(_daily_master_payload()).encode("utf-8"),
        session_date="2026-12-24",
    )
    assert parsed["security_controls_missing"] == []
    control = parsed["security_controls"][next(iter(WATCHLIST))]
    assert control["trade_status"] == 1
    assert control["series"] == "EQ"
    assert control["surveillance_status"] == ""
    assert control["upper_price"] == "110"
    assert control["lower_price"] == "90"
    assert control["previous_close"] == "100"
    assert control["cas_eligible"] is True
    assert control["master_session_date"] == "2026-12-24"


def test_security_control_allows_active_clean_eq_away_from_circuit():
    control = {
        "trade_status": 1, "series": "EQ", "surveillance_status": "",
        "upper_price": "110", "lower_price": "90", "cas_eligible": True,
    }
    result = evaluate_security_control(control, side="LONG", ltp="100")
    assert result["allowed"] is True
    assert result["status"] == "CLEAR"
    assert result["price_band_status"] == "STATIC_BAND_CHECKED"


@pytest.mark.parametrize("control,ltp,reason", [
    ({"trade_status": 0, "series": "EQ", "surveillance_status": ""}, "100",
     "SECURITY_NOT_ACTIVE_IN_FYERS_MASTER"),
    ({"trade_status": 1, "series": "BE", "surveillance_status": ""}, "100",
     "SECURITY_SERIES_NOT_INTRADAY_EQ"),
    ({"trade_status": 1, "series": "EQ", "surveillance_status": "ASM Stage I"}, "100",
     "SECURITY_UNDER_ASM_GSM_SURVEILLANCE"),
    ({"trade_status": 1, "series": "EQ", "surveillance_status": None}, "100",
     "SECURITY_SURVEILLANCE_STATUS_UNKNOWN"),
    ({"trade_status": 1, "series": "EQ", "surveillance_status": "",
      "upper_price": "110", "lower_price": "90"}, "109.6",
     "SECURITY_NEAR_UPPER_CIRCUIT"),
    ({"trade_status": 1, "series": "EQ", "surveillance_status": "",
      "upper_price": "110", "lower_price": "90"}, "90.4",
     "SECURITY_NEAR_LOWER_CIRCUIT"),
    ({"trade_status": 1, "series": "EQ", "surveillance_status": "",
      "upper_price": "110"}, "100", "CIRCUIT_BAND_INCOMPLETE"),
])
def test_security_control_fails_closed_for_restrictions_and_circuit_proximity(control,ltp,reason):
    result = evaluate_security_control(control, side="LONG", ltp=ltp)
    assert result["allowed"] is False
    assert reason in result["reasons"]


def test_security_control_rejects_price_outside_published_circuit_band():
    control = {
        "trade_status": 1, "series": "EQ", "surveillance_status": "",
        "upper_price": "110", "lower_price": "90",
    }
    result = evaluate_security_control(control, side="SHORT", ltp="111")
    assert result["allowed"] is False
    assert "SECURITY_LTP_OUTSIDE_PUBLISHED_CIRCUIT_BAND" in result["reasons"]


def test_security_control_requires_valid_side_and_positive_price():
    control = {"trade_status": 1, "series": "EQ", "surveillance_status": ""}
    invalid_side = evaluate_security_control(control, side="BUY", ltp="100")
    assert invalid_side["allowed"] is False
    assert "SECURITY_SIDE_INVALID" in invalid_side["reasons"]
    assert evaluate_security_control(control, side="LONG", ltp="NaN")["allowed"] is False
