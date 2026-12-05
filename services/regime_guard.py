"""Persisted two-confirmation market-regime hysteresis using distinct completed bars."""
from core.database import connect

def confirm_regime(raw_regime,session_date,bar_timestamp):
    allowed={"STRONG_BULLISH","WEAK_BULLISH","STRONG_BEARISH","WEAK_BEARISH"}
    if raw_regime not in allowed:
        with connect() as db:
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_candidate','')")
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_confirmations','0')")
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_last_bar',?)",(str(bar_timestamp),))
        return {"confirmed":False,"regime":raw_regime,"confirmations":0}
    with connect() as db:
        old=db.execute("SELECT value FROM app_state WHERE key='regime_candidate'").fetchone()
        count=db.execute("SELECT value FROM app_state WHERE key='regime_confirmations'").fetchone()
        prior_date=db.execute("SELECT value FROM app_state WHERE key='regime_session_date'").fetchone()
        last_bar=db.execute("SELECT value FROM app_state WHERE key='regime_last_bar'").fetchone()
        n=int(count["value"]) if count else 0
        if not prior_date or prior_date["value"]!=session_date:n=0
        if old and old["value"]==raw_regime:
            if not last_bar or last_bar["value"]!=str(bar_timestamp):n+=1
        else:n=1
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_candidate',?)",(raw_regime,))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_confirmations',?)",(str(n),))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_session_date',?)",(session_date,))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_last_bar',?)",(str(bar_timestamp),))
    return {"confirmed":n>=2,"regime":raw_regime,"confirmations":n,"required":2}
