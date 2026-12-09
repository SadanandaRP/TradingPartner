"""Shared deterministic test configuration; never imported by application code."""
import pytest


@pytest.fixture(autouse=True)
def provide_test_paper_capital(monkeypatch):
    # Synthetic fixture only. Production reads the user's local .env setting.
    monkeypatch.setenv("PAPER_STARTING_CAPITAL", "12345.67")
