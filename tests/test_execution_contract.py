from services.execution_contract import build_executable_order_terms


def _signal(side="LONG"):
    return {
        "side": side, "entry_reference": "100", "stop_loss": "98.6",
        "one_r": "1.4", "target_price": "102.8", "tick_size": "0.05",
        "runway_constraints": {"adr_abs": "10", "day_open": "100", "session_high":"100",
            "session_low":"100", "obstacles": ["120"], "atr14": "1.4",
            "pullback_low": "99.3", "pullback_high": "100"},
    }


def test_shared_order_terms_use_executable_side_of_quote_for_long_and_short():
    long = build_executable_order_terms(_signal("LONG"), {
        "quote_valid": True, "quote_fresh": True, "source": "FYERS", "bid": "100.00", "ask": "100.10"
    })
    short_signal = {
        **_signal("SHORT"), "entry_reference": "100", "stop_loss": "101.3",
        "one_r": "1.3", "target_price": "97.4",
        "runway_constraints": {"adr_abs": "10", "day_open": "100", "session_high":"100",
            "session_low":"100", "obstacles": ["80"], "atr14": "1.3",
            "pullback_low": "100", "pullback_high": "100.6"},
    }
    short = build_executable_order_terms(short_signal, {
        "quote_valid": True, "quote_fresh": True, "source": "FYERS", "bid": "99.90", "ask": "100.00"
    })
    assert long["entry_price"] == "100.10"
    assert long["one_r"] == "1.50"
    assert long["target_price"] == "103.10"
    assert short["entry_price"] == "99.90"
    assert short["one_r"] == "1.40"
    assert short["target_price"] == "97.10"


def test_shared_order_terms_reject_non_executable_or_crossed_quote():
    signal = _signal()
    try:
        build_executable_order_terms(signal, {
            "quote_valid": False, "quote_fresh": True, "bid": "100", "ask": "100.05"
        })
    except ValueError as exc:
        assert "FRESH_VALID_TWO_SIDED_QUOTE_REQUIRED" in str(exc)
    else:
        raise AssertionError("non-executable quote must be rejected")
    try:
        build_executable_order_terms(signal, {
            "quote_valid": True, "quote_fresh": True, "bid": "100.10", "ask": "100.00"
        })
    except ValueError as exc:
        assert "CROSSED_QUOTE" in str(exc)
    else:
        raise AssertionError("crossed quote must be rejected")


def test_executable_contract_rejects_quote_that_consumes_two_r_runway():
    signal = _signal("LONG")
    signal["runway_constraints"] = {
        "adr_abs": "20", "day_open": "100", "session_high":"100", "session_low":"100", "atr14":"1.4", "pullback_low":"99.3", "pullback_high":"100", "obstacles": ["103.00"]
    }
    try:
        build_executable_order_terms(signal, {
            "quote_valid": True, "quote_fresh": True, "source": "FYERS",
            "bid": "100.00", "ask": "100.10",
        })
    except ValueError as exc:
        assert "EXECUTABLE_MINIMUM_2R_RUNWAY_NOT_AVAILABLE" in str(exc)
    else:
        raise AssertionError("quote-side entry must not consume the required 2R runway")


def test_executable_contract_rejects_target_beyond_forward_obstacle():
    signal = _signal("LONG")
    signal["target_price"] = "106"
    signal["runway_constraints"] = {
        "adr_abs": "20", "day_open": "100", "session_high":"100", "session_low":"100", "atr14":"1.4", "pullback_low":"99.3", "pullback_high":"100", "obstacles": ["104.50"]
    }
    try:
        build_executable_order_terms(signal, {
            "quote_valid": True, "quote_fresh": True, "source": "FYERS",
            "bid": "100.00", "ask": "100.10",
        })
    except ValueError as exc:
        assert "EXECUTABLE_TARGET_EXCEEDS_OBSTACLE_OR_ADR_BOUNDARY" in str(exc)
    else:
        raise AssertionError("executable target must remain inside the obstacle boundary")


def test_executable_contract_rejects_tick_rounding_below_two_r():
    signal = {
        "side": "LONG", "entry_reference": "100", "stop_loss": "98.99",
        "one_r": "1.01", "target_price": "102.02", "tick_size": "0.05",
        "runway_constraints": {"adr_abs": "10", "day_open": "100", "session_high":"100",
            "session_low":"100", "obstacles": ["120"], "atr14": "1.0",
            "pullback_low": "99.49", "pullback_high": "100.5"},
    }
    try:
        build_executable_order_terms(signal, {
            "quote_valid": True, "quote_fresh": True, "source": "FYERS",
            "bid": "100", "ask": "100",
        })
    except ValueError as exc:
        assert "EXECUTABLE_TARGET_ROUNDING_COMPRESSES_BELOW_2R" in str(exc)
    else:
        raise AssertionError("conservative tick rounding must not compress target below 2R")
