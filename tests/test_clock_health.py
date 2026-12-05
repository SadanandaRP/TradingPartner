import services.clock_health as clock_health

def test_dual_ntp_sources_within_50ms_authorize_clock_status(monkeypatch):
    monkeypatch.setattr(clock_health,"_query_ntp",lambda host:
        ((0.010,0.020) if host=="time.google.com" else (-0.010,0.025)))
    result=clock_health.get_clock_health(force=True)
    assert result["status"]=="VALID"
    assert result["max_absolute_offset_ms"]==10.0
    assert result["inter_source_skew_ms"]==20.0

def test_dual_ntp_rejects_large_offset_or_source_disagreement(monkeypatch):
    monkeypatch.setattr(clock_health,"_query_ntp",lambda host:
        ((0.060,0.020) if host=="time.google.com" else (0.0,0.020)))
    result=clock_health.get_clock_health(force=True)
    assert result["status"]=="DEGRADED"
    assert result["reason"]=="DUAL_NTP_SYNC_NOT_VERIFIED_WITHIN_50MS"

def test_dual_ntp_unavailable_source_never_reports_valid(monkeypatch):
    def query(host):
        if host=="time.google.com":return 0.001,0.02
        raise OSError("network unavailable")
    monkeypatch.setattr(clock_health,"_query_ntp",query)
    result=clock_health.get_clock_health(force=True)
    assert result["status"]=="UNVERIFIED"
    assert len(result["sources"])==1
