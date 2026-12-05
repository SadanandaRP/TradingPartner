import services.clock_health as clock_health


def _measurement(offset, delay=0.020, root_delay=0.0, root_dispersion=0.0):
    return offset, delay, root_delay, root_dispersion


def test_two_consistent_ntp_sources_within_limits_authorize_clock(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.010 if host == "time.google.com" else -0.010),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "VALID"
    assert result["max_absolute_offset_ms"] == 10.0
    assert result["inter_source_skew_ms"] == 20.0
    assert result["required_sources"] == 2


def test_ntp_rejects_any_responding_source_over_absolute_offset_limit(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.060 if host == "time.google.com" else 0.0),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["reason"] == "NTP_OFFSET_EXCEEDS_50MS"


def test_ntp_unavailable_source_never_reports_valid_with_only_one_source(monkeypatch):
    def query(host):
        if host == "time.google.com":
            return _measurement(0.001)
        raise OSError("network unavailable")

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "UNVERIFIED"
    assert len(result["sources"]) == 1
    assert result["reason"] == "INSUFFICIENT_NTP_SOURCES"


def test_wall_clock_step_invalidates_cached_ntp_result(monkeypatch):
    calls = []
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: (calls.append(host) or _measurement(0.001)),
    )
    monkeypatch.setattr(clock_health, "_cache", {"status": "VALID"})
    monkeypatch.setattr(clock_health, "_cache_at", 100.0)
    monkeypatch.setattr(clock_health, "_cache_wall_at", 1000.0)
    monkeypatch.setattr(clock_health.time, "monotonic", lambda: 101.0)
    monkeypatch.setattr(clock_health.time, "time", lambda: 1001.1)
    result = clock_health.get_clock_health()
    assert result["status"] == "VALID"
    assert len(calls) == 3


def test_two_consistent_sources_can_pass_when_one_provider_times_out(monkeypatch):
    def query(host):
        if host == "time.cloudflare.com":
            raise TimeoutError("provider unavailable")
        return _measurement(0.008 if host == "time.google.com" else 0.012, delay=0.030)

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "VALID"
    assert len(result["sources"]) == 2
    assert result["required_sources"] == 2
    assert result["configured_sources"] == 3


def test_three_responding_sources_must_all_agree_within_skew_limit(monkeypatch):
    offsets = {
        "time.google.com": 0.0,
        "time.cloudflare.com": 0.010,
        "time.windows.com": 0.070,
    }
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(offsets[host]),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["inter_source_skew_ms"] == 70.0
    assert result["reason"] == "NTP_OFFSET_EXCEEDS_50MS"


def test_high_path_uncertainty_blocks_clock_even_with_small_offset(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.001, delay=0.120),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["reason"] == "NTP_MEASUREMENT_UNCERTAINTY_EXCEEDS_50MS"
    assert result["max_measurement_uncertainty_ms"] == 60.0


def test_root_dispersion_is_included_in_uncertainty(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.001, delay=0.020, root_dispersion=0.060),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["reason"] == "NTP_MEASUREMENT_UNCERTAINTY_EXCEEDS_50MS"
    assert result["max_measurement_uncertainty_ms"] == 70.0


def test_non_finite_or_malformed_measurement_is_rejected(monkeypatch):
    def query(host):
        if host == "time.google.com":
            return float("nan"), 0.02, 0.0, 0.0
        if host == "time.cloudflare.com":
            return _measurement(0.001, delay=-0.001)
        return _measurement(0.001)

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "UNVERIFIED"
    assert "ValueError" in result["errors"]["time.google.com"]
    assert len(result["sources"]) == 2 - 1


def test_negative_round_trip_is_rejected(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.001, delay=-0.001),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "UNVERIFIED"
    assert len(result["sources"]) == 0


def test_ntp_uncertainty_threshold_is_reported_separately(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.001),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["max_measurement_uncertainty_ms"] == 10.0
    assert result["max_allowed_measurement_uncertainty_ms"] == 50.0
