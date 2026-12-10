from decimal import Decimal

from services.trade_excursion_analytics import (
    bucket_for_r,
    finalize_excursion_metrics,
    net_r_at_mark,
    update_excursion_state,
)


def test_executable_net_r_uses_side_correct_mark_and_costs():
    long_r = net_r_at_mark("LONG", "100", "102", "1", 10)
    short_r = net_r_at_mark("SHORT", "100", "98", "1", 10)
    # The notional-based exchange/tax friction differs with the executable
    # exit price, even when gross movement is the same in R terms.
    assert long_r < short_r
    assert long_r < Decimal("2")
    assert short_r < Decimal("2")


def test_bucket_boundaries_are_stable():
    assert bucket_for_r("-1.2") == "BELOW_MINUS_1R"
    assert bucket_for_r("-1") == "MINUS_1_TO_0R"
    assert bucket_for_r("0") == "0_TO_1R"
    assert bucket_for_r("1") == "1_TO_2R"
    assert bucket_for_r("5") == "5R_PLUS"


def test_live_excursion_state_tracks_mfe_mae_and_observed_time():
    first = update_excursion_state(
        {}, side="LONG", entry="100", initial_stop="99", quantity=1000,
        mark="102", observed_at="2026-12-08T09:30:00+00:00",
    )
    second = update_excursion_state(
        first, side="LONG", entry="100", initial_stop="99", quantity=1000,
        mark="98.5", observed_at="2026-12-08T09:30:10+00:00",
    )
    assert Decimal(second["mfe_r"]) > 0
    assert Decimal(second["mae_r"]) < 0
    assert second["observation_count"] == 2
    assert second["time_in_r_buckets"]["1_TO_2R"] == 10.0


def test_final_metrics_compute_net_realised_r_and_profit_given_back():
    result = finalize_excursion_metrics(
        {"mfe_r": "3.5", "mae_r": "-0.8", "time_in_r_buckets": {"2_TO_3R": 600}},
        realised_net_pnl="20", one_r="2", quantity=10,
    )
    assert Decimal(result["realised_r"]) == Decimal("1")
    assert Decimal(result["profit_given_back_r"]) == Decimal("2.5")
    assert result["mae_r"] == "-0.8"



def test_small_quantity_excursion_cost_uses_brokerage_cap_not_flat_forty_rupees():
    from services.trading_costs import round_trip_cost_per_share

    cost = round_trip_cost_per_share(
        entry_price="100", exit_price="101", quantity=1, side="LONG"
    )
    assert Decimal("0") < cost < Decimal("1")
