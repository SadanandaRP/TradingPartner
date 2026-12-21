from services.execution_contract import build_executable_order_terms


def _signal(side="LONG"):
    return {
        "side": side, "entry_reference": "100", "stop_loss": "98",
        "one_r": "2", "target_price": "104", "tick_size": "0.05",
    }


def test_shared_order_terms_use_executable_side_of_quote_for_long_and_short():
    long = build_executable_order_terms(_signal("LONG"), {
        "quote_valid": True, "quote_fresh": True, "source": "FYERS", "bid": "100.00", "ask": "100.10"
    })
    short_signal = {
        **_signal("SHORT"), "entry_reference": "100", "stop_loss": "102",
        "target_price": "96",
    }
    short = build_executable_order_terms(short_signal, {
        "quote_valid": True, "quote_fresh": True, "source": "FYERS", "bid": "99.90", "ask": "100.00"
    })
    assert long["entry_price"] == "100.10"
    assert long["one_r"] == "2.10"
    assert long["target_price"] == "104.30"
    assert short["entry_price"] == "99.90"
    assert short["one_r"] == "2.10"
    assert short["target_price"] == "95.70"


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
