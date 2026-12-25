import pytest
from services.paper_broker import _validate_max_open_positions, _validate_quantity
from services.paper_risk_config import MAX_OPEN_POSITIONS


def test_paper_broker_quantity_validation_has_no_fixed_share_ceiling():
    # The broker validates integer shape only; risk, cash, volume and depth
    # limits are enforced by the shared entry policy before a strategy fill.
    assert _validate_quantity(2500) == 2500
    for value in (0, -1, True, 1.0, "10"):
        with pytest.raises(ValueError, match="positive integer"):
            _validate_quantity(value)


def test_paper_broker_enforces_centrally_configured_position_limit():
    assert MAX_OPEN_POSITIONS in {1, 2}
    assert _validate_max_open_positions() == MAX_OPEN_POSITIONS
    assert _validate_max_open_positions(MAX_OPEN_POSITIONS) == MAX_OPEN_POSITIONS
    for value in ({1, 2} - {MAX_OPEN_POSITIONS}) | {3, 4, 0, -1, True, 2.0, "2"}:
        with pytest.raises(ValueError, match="max_open_positions"):
            _validate_max_open_positions(value)


def test_manual_paper_api_accepts_quantity_above_legacy_1000_share_cap():
    from routers.api import Trade

    trade = Trade(
        symbol="NSE:RELIANCE-EQ", side="LONG", quantity=25000,
        stop_loss="99", target_price="103",
    )
    assert trade.quantity == 25000


def test_paper_participation_limit_rejects_manual_and_strategy_oversizing():
    from services.paper_broker import _validate_paper_participation

    assert _validate_paper_participation(20, "1000")["maximum_quantity"] == "20.00"
    with pytest.raises(ValueError, match="PAPER_PARTICIPATION_CAP_EXCEEDED"):
        _validate_paper_participation(21, "1000")


@pytest.mark.parametrize("volume", [None, "0", "-1", "NaN", "Infinity", "not-a-volume"])
def test_paper_participation_limit_fails_closed_on_invalid_volume(volume):
    from services.paper_broker import _validate_paper_participation

    with pytest.raises(ValueError, match="PAPER_PARTICIPATION_EVIDENCE_INVALID"):
        _validate_paper_participation(1, volume)


def test_paper_participation_limit_never_rounds_fractional_capacity_up():
    from services.paper_broker import _validate_paper_participation

    with pytest.raises(ValueError, match="PAPER_PARTICIPATION_CAP_EXCEEDED"):
        _validate_paper_participation(1, "49")


def test_paper_mis_leverage_and_minimum_margin_reserve_are_consistent():
    from services.paper_risk_config import MIS_MAX_LEVERAGE, MIS_MIN_MARGIN_PCT

    assert MIS_MAX_LEVERAGE == 4
    assert MIS_MIN_MARGIN_PCT == 25
    assert MIS_MIN_MARGIN_PCT == 100 / MIS_MAX_LEVERAGE


def test_manual_paper_stop_policy_enforces_atr_floor_and_1_5_percent_cap():
    from services.paper_broker import _validate_paper_stop_distance

    result = _validate_paper_stop_distance("100", "98.6", "1.4")
    assert result["distance"] == "1.4"
    assert result["minimum"] == "1.4"
    assert result["maximum"] == "1.50"
    with pytest.raises(ValueError, match="PAPER_STOP_DISTANCE_BELOW_ATR_OR_0_45_PERCENT_FLOOR"):
        _validate_paper_stop_distance("100", "99.5", "1.0")
    with pytest.raises(ValueError, match="PAPER_STOP_DISTANCE_EXCEEDS_1_50_PERCENT_MAXIMUM"):
        _validate_paper_stop_distance("100", "98.4", "1.0")
    with pytest.raises(ValueError, match="PAPER_STOP_DISTANCE_MINIMUM_EXCEEDS_MAXIMUM"):
        _validate_paper_stop_distance("100", "98", "1.6")
