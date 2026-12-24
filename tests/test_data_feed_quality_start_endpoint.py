def test_data_feed_quality_start_endpoint_starts_read_only_observation(monkeypatch):
    import routers.api as api

    monkeypatch.setattr(api, "start_automatic_data_feed_quality_check", lambda: True)
    monkeypatch.setattr(api, "_DATA_FEED_CHECK", {
        "status": "NOT_STARTED", "started_at": None,
        "completed_at": None, "result": None, "error": None,
    })
    monkeypatch.setattr(api, "_DATA_FEED_CHECK_THREAD", None)

    result = api.start_data_feed_quality_check()

    assert result["status"] == "RUNNING"
    assert result["started"] is True
    assert result["expected_symbols"] == len(api.WATCHLIST) + 2
    assert result["entry_authorized"] is False
    assert result["live_orders_enabled"] is False
