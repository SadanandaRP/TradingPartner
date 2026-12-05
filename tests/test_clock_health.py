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


def test_wall_clock_step_invalidates_cached_ntp_result(monkeypatch):
    calls=[]
    monkeypatch.setattr(clock_health,"_query_ntp",lambda host:(calls.append(host) or (0.001,0.02)))
    monkeypatch.setattr(clock_health,"_cache",{"status":"VALID"})
    monkeypatch.setattr(clock_health,"_cache_at",100.0)
    monkeypatch.setattr(clock_health,"_cache_wall_at",1000.0)
    monkeypatch.setattr(clock_health.time,"monotonic",lambda:101.0)
    monkeypatch.setattr(clock_health.time,"time",lambda:1001.1)
    result=clock_health.get_clock_health()
    assert result["status"]=="VALID"
    assert len(calls)==3


def test_dual_ntp_uses_two_consistent_sources_when_one_provider_times_out(monkeypatch):
    def query(host):
        if host=="time.cloudflare.com":
            raise TimeoutError("provider unavailable")
        return ((0.008,0.02) if host=="time.google.com" else (0.012,0.03))
    monkeypatch.setattr(clock_health,"_query_ntp",query)
    result=clock_health.get_clock_health(force=True)
    assert result["status"]=="VALID"
    assert len(result["sources"])==2
    assert result["required_sources"]==2
    assert result["configured_sources"]==3


def test_three_ntp_sources_must_all_agree_within_skew_limit(monkeypatch):
    monkeypatch.setattr(clock_health,"_query_ntp",lambda host:
        ({"time.google.com":0.0,"time.cloudflare.com":0.01,"time.windows.com":0.07}[host],0.02))
    result=clock_health.get_clock_health(force=True)
    assert result["status"]=="DEGRADED"
    assert result["inter_source_skew_ms"]==70.0
