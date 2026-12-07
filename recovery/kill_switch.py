"""Persistent hierarchical kill-switch state; never claims broker cancellation."""
from __future__ import annotations
from datetime import datetime,timezone
import json, sqlite3, uuid

LEVELS=("STRATEGY","RISK_GUARDIAN","EXECUTION_GATEWAY","ACCOUNT_FREEZE")
def initialize(conn: sqlite3.Connection):
    conn.execute("""CREATE TABLE IF NOT EXISTS kill_switch_events(
      event_id TEXT PRIMARY KEY, level TEXT NOT NULL, action TEXT NOT NULL,
      actor TEXT NOT NULL, reason TEXT NOT NULL, created_at TEXT NOT NULL)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS kill_switch_state(
      level TEXT PRIMARY KEY, active INTEGER NOT NULL, reason TEXT NOT NULL,
      updated_at TEXT NOT NULL)""")
    for level in LEVELS:
        conn.execute("INSERT OR IGNORE INTO kill_switch_state VALUES(?,0,'',?)",(level,datetime.now(timezone.utc).isoformat()))

def activate(conn: sqlite3.Connection, *, level: str, actor: str, reason: str):
    if level not in LEVELS or not actor.strip() or not reason.strip(): raise ValueError("Valid level, actor and reason required")
    initialize(conn); now=datetime.now(timezone.utc).isoformat()
    conn.execute("UPDATE kill_switch_state SET active=1,reason=?,updated_at=? WHERE level=?",(reason,now,level))
    conn.execute("INSERT INTO kill_switch_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),level,"ACTIVATE",actor,reason,now))

def entries_blocked(conn: sqlite3.Connection) -> bool:
    initialize(conn)
    hierarchical=conn.execute("SELECT 1 FROM kill_switch_state WHERE active=1 LIMIT 1").fetchone() is not None
    # The legacy dashboard switch remains a supported emergency stop until all
    # clients have migrated to the hierarchical control table.
    try:
        legacy=conn.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
    except sqlite3.OperationalError:
        legacy=None
    legacy_active=bool(legacy and str(legacy["value"]).strip().upper() not in {"OFF","0","FALSE",""})
    return hierarchical or legacy_active

def recovery_authorized(conn: sqlite3.Connection, *, actor: str, reconciliation_complete: bool,
                        integrity_valid: bool, explicit_authorization: bool) -> bool:
    if not (actor.strip() and reconciliation_complete and integrity_valid and explicit_authorization): return False
    initialize(conn)
    now=datetime.now(timezone.utc).isoformat()
    active=conn.execute("SELECT level FROM kill_switch_state WHERE active=1").fetchall()
    try:
        legacy=conn.execute("SELECT value FROM app_state WHERE key='kill_switch'").fetchone()
    except sqlite3.OperationalError:
        legacy=None
    legacy_active=bool(legacy and str(legacy["value"]).strip().upper() not in {"OFF","0","FALSE",""})
    if not active and not legacy_active:return True
    # Only the explicit operator recovery path can clear either generation.
    for row in active:
        level=row[0]
        conn.execute("UPDATE kill_switch_state SET active=0,reason='',updated_at=? WHERE level=?",(now,level))
        conn.execute("INSERT INTO kill_switch_events VALUES(?,?,?,?,?,?)",(str(uuid.uuid4()),level,"RECOVERY",actor,"Reconciled, integrity-valid operator recovery",now))
    if legacy_active and not any(row[0]=="ACCOUNT_FREEZE" for row in active):
        conn.execute("INSERT INTO kill_switch_events VALUES(?,?,?,?,?,?)",
            (str(uuid.uuid4()),"ACCOUNT_FREEZE","RECOVERY",actor,
             "Legacy dashboard freeze cleared after reconciliation",now))
    # Clear the legacy dashboard flag in the same caller-owned transaction so
    # it cannot silently re-freeze entries after hierarchical recovery.
    if legacy is not None:
        conn.execute("UPDATE app_state SET value='OFF' WHERE key='kill_switch'")
    return True
