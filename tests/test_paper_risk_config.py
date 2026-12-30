import pytest

from services.paper_risk_config import _parse_max_open_positions


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1", 1), ("2", 2), ("3", 3), ("4", 4), ("50", 50),
        (" 1 ", 1), (" 12 ", 12), ("01", 1),
    ],
)
def test_paper_position_limit_environment_parser_accepts_positive_integers(raw, expected):
    assert _parse_max_open_positions(raw) == expected


@pytest.mark.parametrize("raw", ["", " ", "0", "-1", "2.0", "true", None])
def test_paper_position_limit_environment_parser_fails_closed(raw):
    with pytest.raises(RuntimeError, match="PAPER_MAX_OPEN_POSITIONS"):
        _parse_max_open_positions(raw)
