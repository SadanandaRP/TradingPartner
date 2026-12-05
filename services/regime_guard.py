"""Persisted two-confirmation market-regime hysteresis using distinct completed 15m bars."""
from datetime import date
from core.database import connect
from core.time_utils import normalize_epoch_seconds,epoch_ist_date

def confirm_regime(raw_regime,session_date,bar_timestamp):
    allowed={"STRONG_BULLISH","WEAK_BULLISH","STRONG_BEARISH","WEAK_BEARISH"}
    try:
        date.fromisoformat(str(session_date))
        bar_ts=normalize_epoch_seconds(bar_timestamp)
        if epoch_ist_date(bar_ts).isoformat()!=str(session_date) or bar_ts%900!=0:
            raise ValueError("bar timestamp must be an aligned 15-minute candle in the supplied IST session")
    except (TypeError,ValueError):
        return {"confirmed":False,"regime":raw_regime,"confirmations":0,"reason":"INVALID_SESSION_OR_15M_BAR_TIMESTAMP"}
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            old=db.execute("SELECT value FROM app_state WHERE key='regime_candidate'").fetchone()
            count=db.execute("SELECT value FROM app_state WHERE key='regime_confirmations'").fetchone()
            prior_date=db.execute("SELECT value FROM app_state WHERE key='regime_session_date'").fetchone()
            last_bar=db.execute("SELECT value FROM app_state WHERE key='regime_last_bar'").fetchone()
            same_session=bool(prior_date and prior_date["value"]==str(session_date))
            n=int(count["value"]) if same_session and count else 0
            previous_ts=int(last_bar["value"]) if same_session and last_bar else None
            candidate=old["value"] if same_session and old else ""
            if previous_ts is not None and bar_ts<=previous_ts:
                db.execute("COMMIT")
                return {"confirmed":candidate==raw_regime and n>=2,"regime":raw_regime,
                    "confirmations":n,"required":2,"reason":"DUPLICATE_OR_OUT_OF_ORDER_BAR"}
            if raw_regime not in allowed:
                n=0
                candidate=""
            elif previous_ts is not None and bar_ts-previous_ts!=900:
                # Require consecutive completed 15m bars, not merely increasing timestamps.
                n=1
                candidate=raw_regime
            elif same_session and candidate==raw_regime:
                n+=1
            else:
                n=1
                candidate=raw_regime
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_candidate',?)",(candidate,))
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_confirmations',?)",(str(n),))
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_session_date',?)",(str(session_date),))
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_last_bar',?)",(str(bar_ts),))
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
    if raw_regime not in allowed:
        return {"confirmed":False,"regime":raw_regime,"confirmations":0,"required":2}
    return {"confirmed":n>=2,"regime":raw_regime,"confirmations":n,"required":2}
