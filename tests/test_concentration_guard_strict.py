import pytest
from risk.concentration_guard import assess_concentration

def test_concentration_uses_pairwise_direction_adjusted_correlation():
    positions=[{"symbol":"A","side":"LONG","sector":"IT","notional":"100"},
               {"symbol":"B","side":"LONG","sector":"BANKS","notional":"100"}]
    matrix={"A":{"B":{"corr_60d":"0.8","corr_15m":"0.7"}}}
    result=assess_concentration(positions,max_sector_fraction="0.6",
      max_single_symbol_fraction="0.6",max_direction_fraction="1",
      correlation_matrix=matrix)
    assert result["entries_allowed"] is False
    assert "correlation:A:B" in result["violations"]

def test_concentration_missing_pair_data_fails_closed():
    positions=[{"symbol":"A","side":"LONG","sector":"IT","notional":"100"},
               {"symbol":"B","side":"SHORT","sector":"BANKS","notional":"100"}]
    result=assess_concentration(positions,max_sector_fraction="0.6",
      max_single_symbol_fraction="0.6",max_direction_fraction="1")
    assert result["entries_allowed"] is False
    assert "correlation_data_missing:A:B" in result["violations"]

def test_concentration_rejects_nonfinite_and_invalid_correlation():
    with pytest.raises(ValueError):
        assess_concentration([{"symbol":"A","side":"LONG","sector":"IT","notional":"NaN"}])
