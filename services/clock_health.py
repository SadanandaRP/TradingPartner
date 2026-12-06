"""Fail-closed NTP clock verification for timestamp-sensitive entry gates.

The reported offset is the standard four-timestamp NTP estimate.  The
uncertainty estimate is deliberately conservative: half the measured network
round-trip delay plus the server's root dispersion and half its root delay.
All responding sources are considered; a disagreeing source is never silently
discarded to make the clock gate pass.
"""
from __future__ import annotations

from datetime import datetime, timezone
import math
import socket
import struct
import threading
import time

NTP_EPOCH_DELTA = 2208988800
# Selected from repeated live-network measurements: Windows and Meta/Facebook
# were the only two independent operators consistently below the strict 50 ms
# measurement-uncertainty limit on the deployment network. Facebook documents
# leap smearing; retain the strict offset/skew/uncertainty checks below.
NTP_SERVERS = ("time.windows.com", "time.facebook.com")
MAX_OFFSET_SECONDS = 0.050
MAX_INTER_SOURCE_SKEW_SECONDS = 0.050
MAX_ROUND_TRIP_SECONDS = 1.0
MAX_ROOT_DISTANCE_SECONDS = 1.0
MAX_MEASUREMENT_UNCERTAINTY_SECONDS = 0.050
# NTP clock-filter sampling: select the lowest-delay valid probe per provider.
# This reduces transient queueing/jitter without weakening any quality limit.
NTP_SAMPLES_PER_SOURCE = 5
_CACHE_TTL_SECONDS = 60.0

_lock = threading.RLock()
_cache = None
_cache_at = 0.0
_cache_wall_at = 0.0


def _ntp_timestamp(raw: bytes) -> float:
    seconds, fraction = struct.unpack("!II", raw)
    return seconds - NTP_EPOCH_DELTA + fraction / 2**32


def _signed_16_16(raw: bytes) -> float:
    """Decode an NTP signed 16.16 fixed-point field."""
    value = struct.unpack("!i", raw)[0]
    return value / 65536.0


def _unsigned_16_16(raw: bytes) -> float:
    """Decode an NTP unsigned 16.16 fixed-point field."""
    value = struct.unpack("!I", raw)[0]
    return value / 65536.0


class _NtpMeasurement(tuple):
    """Four-value compatible measurement carrying packet diagnostics."""

    def __new__(cls, values, diagnostics):
        instance = super().__new__(cls, values)
        instance.diagnostics = diagnostics
        return instance


def _utc_iso(unix_timestamp: float | None) -> str | None:
    if unix_timestamp is None:
        return None
    return datetime.fromtimestamp(unix_timestamp, timezone.utc).isoformat()


def _query_ntp(host: str) -> tuple[float, float, float, float]:
    """Return offset, network delay, root delay and root dispersion.

    A connected UDP socket restricts received datagrams to the resolved peer
    endpoint.  Monotonic time measures elapsed network time; wall time is used
    only for the NTP epoch timestamps.
    """
    packet = bytearray(48)
    packet[0] = 0x23  # LI=0, VN=4, client mode

    # Resolve/connect before starting the exchange timer: DNS and socket
    # setup are not part of the NTP packet round trip.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(1.0)
        sock.connect((host, 123))
        peer = sock.getpeername()

        # Use a wall-clock epoch timestamp for the NTP packet, but monotonic
        # time for elapsed duration so wall-clock slews do not distort RTT.
        t1 = time.time()
        ntp = t1 + NTP_EPOCH_DELTA
        seconds = int(ntp)
        fraction = int((ntp - seconds) * 2**32)
        originate = struct.pack("!II", seconds, fraction)
        packet[40:48] = originate
        t1_monotonic = time.monotonic()
        sock.send(packet)
        response = sock.recv(512)
        elapsed = time.monotonic() - t1_monotonic
        t4_wall = time.time()
        wall_elapsed = t4_wall - t1

    # A wall-clock step during the probe makes the epoch conversion ambiguous.
    # Reject it rather than publishing an apparently precise offset.
    if abs(wall_elapsed - elapsed) > MAX_OFFSET_SECONDS:
        raise ValueError("System wall clock changed during NTP measurement")

    t4 = t1 + elapsed

    if len(response) < 48:
        raise ValueError("NTP response shorter than 48 bytes")

    leap = response[0] >> 6
    version = (response[0] >> 3) & 7
    mode = response[0] & 7
    stratum = response[1]
    if leap == 3 or version not in {3, 4} or mode != 4 or not 1 <= stratum <= 15:
        raise ValueError("NTP server response is unsynchronized or invalid")
    if response[24:32] != originate:
        raise ValueError("NTP originate timestamp does not match request")

    root_delay = _signed_16_16(response[4:8])
    root_dispersion = _unsigned_16_16(response[8:12])
    if not math.isfinite(root_delay) or not math.isfinite(root_dispersion):
        raise ValueError("NTP root quality fields are not finite")
    if abs(root_delay) > MAX_ROOT_DISTANCE_SECONDS:
        raise ValueError("NTP root delay exceeds the accepted quality bound")
    if root_dispersion > MAX_ROOT_DISTANCE_SECONDS:
        raise ValueError("NTP root dispersion exceeds the accepted quality bound")

    receive_raw = response[32:40]
    transmit_raw = response[40:48]
    if receive_raw == bytes(8) or transmit_raw == bytes(8):
        raise ValueError("NTP server returned a zero receive/transmit timestamp")
    t2 = _ntp_timestamp(receive_raw)
    t3 = _ntp_timestamp(transmit_raw)
    if t3 < t2:
        raise ValueError("NTP server timestamps are out of order")

    delay = elapsed - (t3 - t2)
    offset = ((t2 - t1) + (t3 - t4)) / 2
    if not math.isfinite(delay) or not math.isfinite(offset):
        raise ValueError("NTP calculation produced a non-finite result")
    if delay < 0 or delay > MAX_ROUND_TRIP_SECONDS:
        raise ValueError("NTP round-trip delay is outside the accepted bound")

    reference_raw = response[16:24]
    reference_timestamp = (
        _ntp_timestamp(reference_raw) if reference_raw != bytes(8) else None
    )
    reference_id_raw = response[12:16]
    reference_id_ascii = "".join(
        chr(value) if 32 <= value <= 126 else "." for value in reference_id_raw
    )
    diagnostics = {
        "resolved_peer": {"ip": peer[0], "port": peer[1]},
        "leap_indicator": leap,
        "version": version,
        "mode": mode,
        "stratum": stratum,
        "reference_id_hex": reference_id_raw.hex(),
        "reference_id_ascii": reference_id_ascii,
        "reference_timestamp_utc": _utc_iso(reference_timestamp),
        "root_delay_raw_hex": response[4:8].hex(),
        "root_dispersion_raw_hex": response[8:12].hex(),
        "root_delay_ms": round(root_delay * 1000, 3),
        "root_dispersion_ms": round(root_dispersion * 1000, 3),
        "originate_timestamp_hex": response[24:32].hex(),
        "receive_timestamp_utc": _utc_iso(t2),
        "transmit_timestamp_utc": _utc_iso(t3),
        "client_send_timestamp_utc": _utc_iso(t1),
        "client_receive_wall_timestamp_utc": _utc_iso(t4_wall),
        "client_receive_estimated_timestamp_utc": _utc_iso(t4),
        "server_processing_ms": round((t3 - t2) * 1000, 3),
        "network_round_trip_ms": round(elapsed * 1000, 3),
        "wall_elapsed_ms": round(wall_elapsed * 1000, 3),
        "monotonic_elapsed_ms": round(elapsed * 1000, 3),
        "wall_vs_monotonic_elapsed_delta_ms": round(
            (wall_elapsed - elapsed) * 1000, 3
        ),
        "calculated_offset_ms": round(offset * 1000, 3),
        "calculated_network_delay_ms": round(delay * 1000, 3),
    }
    return _NtpMeasurement(
        (offset, delay, root_delay, root_dispersion), diagnostics
    )


def _measurement_uncertainty(delay: float, root_delay: float, root_dispersion: float) -> float:
    """Conservative bound for path asymmetry and upstream time uncertainty."""
    return delay / 2 + abs(root_delay) / 2 + root_dispersion


def _unpack_measurement(measurement) -> tuple[float, float, float, float]:
    """Validate an NTP measurement returned by _query_ntp."""
    if not isinstance(measurement, (tuple, list)) or len(measurement) != 4:
        raise ValueError("NTP measurement must contain offset, delay, root delay and root dispersion")
    offset, delay, root_delay, root_dispersion = (float(value) for value in measurement)
    if not all(math.isfinite(value) for value in (offset, delay, root_delay, root_dispersion)):
        raise ValueError("NTP measurement contains a non-finite value")
    if delay < 0 or delay > MAX_ROUND_TRIP_SECONDS:
        raise ValueError("NTP round-trip delay is outside the accepted bound")
    if abs(root_delay) > MAX_ROOT_DISTANCE_SECONDS or not 0 <= root_dispersion <= MAX_ROOT_DISTANCE_SECONDS:
        raise ValueError("NTP root quality fields are outside the accepted bound")
    return offset, delay, root_delay, root_dispersion


def _query_ntp_best(host: str):
    """Take a short NTP sample burst and retain the provider's best valid probe.

    NTP clock filtering uses the lowest-delay sample because transient queueing
    inflates path-asymmetry uncertainty. Failed individual probes are tolerated
    only when another valid probe from the same configured provider succeeds.
    The provider itself is never omitted, and its selected sample must still
    pass every existing offset, skew and uncertainty limit.
    """
    valid_samples = []
    sample_errors = []
    first_error = None

    for sample_index in range(NTP_SAMPLES_PER_SOURCE):
        try:
            measurement = _query_ntp(host)
            values = _unpack_measurement(measurement)
            uncertainty = _measurement_uncertainty(values[1], values[2], values[3])
            valid_samples.append((uncertainty, sample_index, measurement, values))
        except Exception as exc:
            if first_error is None:
                first_error = exc
            sample_errors.append(f"{type(exc).__name__}: {str(exc)[:120]}")

    if not valid_samples:
        # Preserve the original failure class for actionable diagnostics.
        if first_error is not None:
            raise first_error
        raise ValueError(f"No valid NTP measurements returned by {host}")

    uncertainty, selected_index, selected_measurement, values = min(
        valid_samples, key=lambda item: (item[0], item[1])
    )
    diagnostics = getattr(selected_measurement, "diagnostics", None)
    if isinstance(diagnostics, dict):
        diagnostics = {
            **diagnostics,
            "probe_attempt_count": NTP_SAMPLES_PER_SOURCE,
            "probe_success_count": len(valid_samples),
            "selected_probe_number": selected_index + 1,
            "probe_uncertainties_ms": [
                round(item[0] * 1000, 3) for item in valid_samples
            ],
            "probe_errors": sample_errors,
        }
    return _NtpMeasurement(values, diagnostics)


def get_clock_health(*, force: bool = False) -> dict:
    """Verify at least two independent sources without suppressing outliers.

    Two is the minimum number of successful providers.  Every responding
    provider must satisfy the offset and uncertainty bounds, and all responding
    providers must agree within the configured inter-source skew.
    """
    global _cache, _cache_at, _cache_wall_at

    now_monotonic = time.monotonic()
    now_wall = time.time()
    with _lock:
        cache_age = now_monotonic - _cache_at
        wall_elapsed = now_wall - _cache_wall_at
        wall_clock_jump = abs(wall_elapsed - cache_age) > MAX_OFFSET_SECONDS
        if (
            not force
            and _cache is not None
            and 0 <= cache_age < _CACHE_TTL_SECONDS
            and not wall_clock_jump
        ):
            return {**_cache, "cache_age_seconds": round(cache_age, 3)}

    measurements = {}
    errors = {}
    for host in NTP_SERVERS:
        try:
            raw_measurement = _query_ntp_best(host)
            offset, delay, root_delay, root_dispersion = _unpack_measurement(raw_measurement)
            uncertainty = _measurement_uncertainty(delay, root_delay, root_dispersion)
            measurements[host] = {
                "offset_ms": round(offset * 1000, 3),
                "round_trip_ms": round(delay * 1000, 3),
                "root_delay_ms": round(root_delay * 1000, 3),
                "root_dispersion_ms": round(root_dispersion * 1000, 3),
                "uncertainty_ms": round(uncertainty * 1000, 3),
                "ntp_diagnostics": getattr(raw_measurement, "diagnostics", None),
            }
        except Exception as exc:
            errors[host] = type(exc).__name__ + ": " + str(exc)[:180]

    offsets = [item["offset_ms"] / 1000 for item in measurements.values()]
    uncertainties = [item["uncertainty_ms"] / 1000 for item in measurements.values()]
    enough_sources = len(measurements) >= 2
    all_offsets_within_limit = enough_sources and all(
        abs(offset) <= MAX_OFFSET_SECONDS for offset in offsets
    )
    all_uncertainties_within_limit = enough_sources and all(
        uncertainty <= MAX_MEASUREMENT_UNCERTAINTY_SECONDS for uncertainty in uncertainties
    )
    sources_agree = enough_sources and (
        max(offsets) - min(offsets) <= MAX_INTER_SOURCE_SKEW_SECONDS
    )
    valid = (
        enough_sources
        and all_offsets_within_limit
        and all_uncertainties_within_limit
        and sources_agree
    )

    status = "VALID" if valid else ("DEGRADED" if enough_sources else "UNVERIFIED")
    reason = None
    if not enough_sources:
        reason = "INSUFFICIENT_NTP_SOURCES"
    elif not all_offsets_within_limit:
        reason = "NTP_OFFSET_EXCEEDS_50MS"
    elif not all_uncertainties_within_limit:
        reason = "NTP_MEASUREMENT_UNCERTAINTY_EXCEEDS_50MS"
    elif not sources_agree:
        reason = "NTP_SOURCES_DISAGREE"

    result = {
        "status": status,
        "sources": measurements,
        "errors": errors,
        "max_absolute_offset_ms": round(
            max((abs(value) * 1000 for value in offsets), default=0), 3
        ),
        "max_measurement_uncertainty_ms": round(
            max((value * 1000 for value in uncertainties), default=0), 3
        ),
        "inter_source_skew_ms": round((max(offsets) - min(offsets)) * 1000, 3)
        if enough_sources else None,
        "required_sources": 2,
        "configured_sources": len(NTP_SERVERS),
        "all_responding_sources_must_pass": True,
        "max_offset_ms": MAX_OFFSET_SECONDS * 1000,
        "max_inter_source_skew_ms": MAX_INTER_SOURCE_SKEW_SECONDS * 1000,
        "max_allowed_measurement_uncertainty_ms": MAX_MEASUREMENT_UNCERTAINTY_SECONDS * 1000,
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
    }
    with _lock:
        _cache = result
        _cache_at = time.monotonic()
        _cache_wall_at = time.time()
    return {**result, "cache_age_seconds": 0.0}
