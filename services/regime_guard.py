"""Persisted two-confirmation market-regime hysteresis."""
from datetime import datetime,timezone
from core.database import connect
from core.journal import append_event

def confirm_regime(raw_regime,session_date):
    allowed={"BULL_TREND","BEAR_TREND"}
    if raw_regime not in allowed:
        with connect() as db:
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_candidate','')")
            db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_confirmations','0')")
        return {"confirmed":False,"regime":raw_regime,"confirmations":0}
    with connect() as db:
        old=db.execute("SELECT value FROM app_state WHERE key='regime_candidate'").fetchone()
        count=db.execute("SELECT value FROM app_state WHERE key='regime_confirmations'").fetchone()
        n=int(count["value"]) if count else 0
        if old and old["value"]==raw_regime:n+=1
        else:n=1
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_candidate',?)",(raw_regime,))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_confirmations',?)",(str(n),))
        db.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('regime_session_date',?)",(session_date,))
    return {"confirmed":n>=2,"regime":raw_regime,"confirmations":n,"required":2}
