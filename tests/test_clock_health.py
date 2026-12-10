import pytest
import services.clock_health as clock_health


def _measurement(offset, delay=0.020, root_delay=0.0, root_dispersion=0.0):
    return offset, delay, root_delay, root_dispersion


def test_two_consistent_ntp_sources_within_limits_authorize_clock(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.010 if host == "time.windows.com" else -0.010),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "VALID"
    assert result["max_absolute_offset_ms"] == 10.0
    assert result["inter_source_skew_ms"] == 20.0
    assert result["required_sources"] == 2
    assert result["configured_sources"] == 3
    assert tuple(result["sources"]) == clock_health.NTP_SERVERS


def test_ntp_rejects_any_responding_source_over_absolute_offset_limit(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.060 if host == "time.windows.com" else 0.0),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["reason"] == "NTP_OFFSET_EXCEEDS_50MS"


def test_ntp_unavailable_source_never_reports_valid_with_only_one_source(monkeypatch):
    def query(host):
        if host == "time.windows.com":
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
    assert len(calls) == len(clock_health.NTP_SERVERS) * clock_health.NTP_SAMPLES_PER_SOURCE


def test_two_provider_timeouts_fail_closed_when_only_one_source_remains(monkeypatch):
    def query(host):
        if host in {"time.google.com", "time.cloudflare.com"}:
            raise TimeoutError("provider unavailable")
        return _measurement(0.008, delay=0.030)

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "UNVERIFIED"
    assert len(result["sources"]) == 1
    assert result["required_sources"] == 2
    assert result["configured_sources"] == 3
    assert "TimeoutError" in result["errors"]["time.google.com"]
    assert "TimeoutError" in result["errors"]["time.cloudflare.com"]


def test_both_configured_sources_must_agree_within_skew_limit(monkeypatch):
    offsets = {
        "time.windows.com": -0.030,
        "time.google.com": 0.030,
        "time.cloudflare.com": 0.030,
    }
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(offsets[host]),
    )
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "DEGRADED"
    assert result["inter_source_skew_ms"] == 60.0
    assert result["reason"] == "NTP_SOURCES_DISAGREE"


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


def test_non_finite_or_malformed_measurements_are_rejected(monkeypatch):
    def query(host):
        if host == "time.windows.com":
            return float("nan"), 0.02, 0.0, 0.0
        return _measurement(0.001, delay=-0.001)

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)
    assert result["status"] == "UNVERIFIED"
    assert "ValueError" in result["errors"]["time.windows.com"]
    assert "ValueError" in result["errors"]["time.google.com"]
    assert len(result["sources"]) == 0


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


def _ntp_wire_timestamp(unix_seconds):
    ntp_seconds = int(unix_seconds + clock_health.NTP_EPOCH_DELTA)
    fraction = int(((unix_seconds + clock_health.NTP_EPOCH_DELTA) - ntp_seconds) * 2**32)
    return __import__("struct").pack("!II", ntp_seconds, fraction)


class _FakeNtpSocket:
    def __init__(self, *, connect_callback=None):
        self.connect_callback = connect_callback
        self.request = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def settimeout(self, value):
        self.timeout = value

    def connect(self, address):
        if self.connect_callback:
            self.connect_callback()
        self.address = address

    def getpeername(self):
        return ("192.0.2.10", 123)

    def send(self, packet):
        self.request = bytes(packet)

    def recv(self, size):
        response = bytearray(48)
        response[0] = 0x24  # LI=0, VN=4, server mode
        response[1] = 2
        response[24:32] = self.request[40:48]
        response[32:40] = _ntp_wire_timestamp(1000.010)
        response[40:48] = _ntp_wire_timestamp(1000.010)
        return bytes(response)


def test_ntp_round_trip_timer_starts_after_socket_connection(monkeypatch):
    connected = []
    fake_socket = _FakeNtpSocket(connect_callback=lambda: connected.append(True))
    monotonic_values = iter((10.0, 10.040))
    wall_values = iter((1000.0, 1000.040))

    def monotonic_after_connect():
        assert connected, "RTT timer must not start before socket connection"
        return next(monotonic_values)

    monkeypatch.setattr(clock_health.socket, "socket", lambda *args: fake_socket)
    monkeypatch.setattr(clock_health.time, "monotonic", monotonic_after_connect)
    monkeypatch.setattr(clock_health.time, "time", lambda: next(wall_values))

    measurement = clock_health._query_ntp("time.windows.com")
    _, delay, _, _ = measurement

    assert connected == [True]
    assert delay == pytest.approx(0.040, abs=0.00001)
    assert measurement.diagnostics["resolved_peer"] == {
        "ip": "192.0.2.10",
        "port": 123,
    }
    assert measurement.diagnostics["stratum"] == 2
    assert measurement.diagnostics["root_delay_raw_hex"] == "00000000"
    assert measurement.diagnostics["reference_id_hex"] == "00000000"
    assert measurement.diagnostics["network_round_trip_ms"] == pytest.approx(40.0)
    assert measurement.diagnostics["wall_vs_monotonic_elapsed_delta_ms"] == pytest.approx(0.0)


def test_ntp_probe_rejects_wall_clock_step_during_exchange(monkeypatch):
    fake_socket = _FakeNtpSocket()
    monotonic_values = iter((10.0, 10.040))
    wall_values = iter((1000.0, 1000.200))
    monkeypatch.setattr(clock_health.socket, "socket", lambda *args: fake_socket)
    monkeypatch.setattr(clock_health.time, "monotonic", lambda: next(monotonic_values))
    monkeypatch.setattr(clock_health.time, "time", lambda: next(wall_values))

    with pytest.raises(ValueError, match="wall clock changed"):
        clock_health._query_ntp("time.windows.com")


def test_ntp_clock_filter_selects_lowest_uncertainty_sample_per_source(monkeypatch):
    samples = {
        "time.windows.com": iter((0.120, 0.040, 0.020, 0.080, 0.060)),
        "time.google.com": iter((0.100, 0.030, 0.018, 0.070, 0.050)),
    }

    def query(host):
        return _measurement(0.001, delay=next(samples[host]))

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)

    assert result["status"] == "VALID"
    assert result["sources"]["time.windows.com"]["round_trip_ms"] == 20.0
    assert result["sources"]["time.google.com"]["round_trip_ms"] == 18.0
    assert result["sources"]["time.windows.com"]["uncertainty_ms"] == 10.0
    assert result["sources"]["time.google.com"]["uncertainty_ms"] == 9.0


def test_ntp_clock_filter_does_not_hide_persistently_high_uncertainty(monkeypatch):
    monkeypatch.setattr(
        clock_health,
        "_query_ntp",
        lambda host: _measurement(0.001, delay=0.120),
    )
    result = clock_health.get_clock_health(force=True)

    assert result["status"] == "DEGRADED"
    assert result["reason"] == "NTP_MEASUREMENT_UNCERTAINTY_EXCEEDS_50MS"
    assert result["max_measurement_uncertainty_ms"] == 60.0



def test_clock_verification_remains_valid_with_any_two_independent_sources(monkeypatch):
    def query(host):
        if host == "time.google.com":
            raise TimeoutError("one provider unavailable")
        return _measurement(0.006 if host == "time.windows.com" else -0.006)

    monkeypatch.setattr(clock_health, "_query_ntp", query)
    result = clock_health.get_clock_health(force=True)

    assert result["status"] == "VALID"
    assert result["required_sources"] == 2
    assert result["configured_sources"] == 3
    assert set(result["sources"]) == {"time.windows.com", "time.cloudflare.com"}
    assert "time.google.com" in result["errors"]
