"""Fail-closed dual-source NTP clock verification for timestamp-sensitive entry gates."""
from __future__ import annotations
from datetime import datetime,timezone
import socket
import struct
import threading
import time

NTP_EPOCH_DELTA=2208988800
NTP_SERVERS=("time.google.com","time.cloudflare.com","time.windows.com")
MAX_OFFSET_SECONDS=0.050
MAX_INTER_SOURCE_SKEW_SECONDS=0.050
MAX_ROUND_TRIP_SECONDS=1.0
_CACHE_TTL_SECONDS=60.0
_lock=threading.RLock()
_cache=None
_cache_at=0.0
_cache_wall_at=0.0

def _ntp_timestamp(raw):
    seconds,fraction=struct.unpack("!II",raw)
    return seconds-NTP_EPOCH_DELTA+fraction/2**32

def _query_ntp(host):
    """Return measured (offset, round_trip_delay) using the four NTP timestamps."""
    packet=bytearray(48)
    packet[0]=0x23  # LI=0, VN=4, client mode
    t1=time.time()
    t1_monotonic=time.monotonic()
    ntp=t1+NTP_EPOCH_DELTA
    sec=int(ntp);frac=int((ntp-sec)*2**32)
    originate=struct.pack("!II",sec,frac)
    packet[40:48]=originate
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
        sock.settimeout(1.0)
        sock.sendto(packet,(host,123))
        response,_=sock.recvfrom(512)
    t4=t1+(time.monotonic()-t1_monotonic)
    if len(response)<48:
        raise ValueError("NTP response shorter than 48 bytes")
    li=response[0]>>6;version=(response[0]>>3)&7;mode=response[0]&7;stratum=response[1]
    if li==3 or version not in {3,4} or mode!=4 or not 1<=stratum<=15:
        raise ValueError("NTP server response is unsynchronized or invalid")
    if response[24:32]!=originate:
        raise ValueError("NTP originate timestamp does not match request")
    t2=_ntp_timestamp(response[32:40]);t3=_ntp_timestamp(response[40:48])
    if t3<t2:
        raise ValueError("NTP server timestamps are out of order")
    delay=(t4-t1)-(t3-t2)
    offset=((t2-t1)+(t3-t4))/2
    if delay<0 or delay>MAX_ROUND_TRIP_SECONDS:
        raise ValueError("NTP round-trip delay is outside the accepted bound")
    return offset,delay

def get_clock_health(*,force=False):
    """Verify two independent NTP sources; no environment override can force VALID."""
    global _cache,_cache_at,_cache_wall_at
    now_mono=time.monotonic()
    now_wall=time.time()
    with _lock:
        cache_age=now_mono-_cache_at
        wall_elapsed=now_wall-_cache_wall_at
        wall_clock_jump=abs(wall_elapsed-cache_age)>MAX_OFFSET_SECONDS
        if (not force and _cache is not None and cache_age<_CACHE_TTL_SECONDS
                and not wall_clock_jump):
            return {**_cache,"cache_age_seconds":round(cache_age,3)}
    measurements={};errors={}
    for host in NTP_SERVERS:
        try:
            offset,delay=_query_ntp(host)
            measurements[host]={"offset_ms":round(offset*1000,3),"round_trip_ms":round(delay*1000,3)}
        except Exception as exc:
            errors[host]=type(exc).__name__+": "+str(exc)[:180]
    offsets=[x["offset_ms"]/1000 for x in measurements.values()]
    valid=(len(offsets)>=2 and max(abs(x) for x in offsets)<=MAX_OFFSET_SECONDS
           and (max(offsets)-min(offsets))<=MAX_INTER_SOURCE_SKEW_SECONDS
           and all(x["round_trip_ms"]<=MAX_ROUND_TRIP_SECONDS*1000 for x in measurements.values()))
    status="VALID" if valid else ("DEGRADED" if len(offsets)>=2 else "UNVERIFIED")
    result={"status":status,"sources":measurements,"errors":errors,
        "max_absolute_offset_ms":round(max((abs(x)*1000 for x in offsets),default=0),3),
        "inter_source_skew_ms":round((max(offsets)-min(offsets))*1000,3) if len(offsets)>=2 else None,
        "required_sources":2,"configured_sources":len(NTP_SERVERS),"max_offset_ms":MAX_OFFSET_SECONDS*1000,
        "max_inter_source_skew_ms":MAX_INTER_SOURCE_SKEW_SECONDS*1000,
        "checked_at_utc":datetime.now(timezone.utc).isoformat(),
        "reason":None if valid else "DUAL_NTP_SYNC_NOT_VERIFIED_WITHIN_50MS"}
    with _lock:
        _cache=result;_cache_at=time.monotonic();_cache_wall_at=time.time()
    return {**result,"cache_age_seconds":0.0}
