"""Persistent, append-only strategy hypothesis and experiment registry."""
from __future__ import annotations
import hashlib, json, sqlite3, uuid
from datetime import datetime, timezone
from typing import Any

def canonical_hash(value: Any) -> str:
    raw=json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def initialize(conn: sqlite3.Connection) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS research_experiments(
      experiment_id TEXT PRIMARY KEY, strategy_version TEXT NOT NULL,
      configuration_hash TEXT NOT NULL, hypothesis TEXT NOT NULL,
      reason TEXT NOT NULL, expected_improvement TEXT NOT NULL,
      parameters_json TEXT NOT NULL, development_period TEXT NOT NULL,
      experiment_count INTEGER NOT NULL, failure_conditions TEXT NOT NULL,
      acceptance_criteria TEXT NOT NULL, rejection_criteria TEXT NOT NULL,
      status TEXT NOT NULL CHECK(status IN ('PROPOSED','RUNNING','ACCEPTED','REJECTED','INVALIDATED')),
      holdout_touched INTEGER NOT NULL DEFAULT 0 CHECK(holdout_touched=0),
      created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS research_decisions(
      decision_id TEXT PRIMARY KEY, experiment_id TEXT NOT NULL,
      decision TEXT NOT NULL CHECK(decision IN ('ACCEPTED','REJECTED','INVALIDATED')),
      reviewer TEXT NOT NULL, evidence_hash TEXT NOT NULL, note TEXT NOT NULL,
      created_at TEXT NOT NULL,
      FOREIGN KEY(experiment_id) REFERENCES research_experiments(experiment_id))""")

def register(conn: sqlite3.Connection, *, hypothesis: str, reason: str,
             expected_improvement: str, parameters: dict, development_period: str,
             experiment_count: int, failure_conditions: str,
             acceptance_criteria: str, rejection_criteria: str,
             strategy_version: str) -> dict:
    required=[hypothesis,reason,expected_improvement,development_period,
              failure_conditions,acceptance_criteria,rejection_criteria,strategy_version]
    if any(not isinstance(x,str) or not x.strip() for x in required):
        raise ValueError("All hypothesis and evaluation fields are required")
    if not isinstance(parameters,dict) or not parameters or experiment_count < 1:
        raise ValueError("Parameters and positive experiment_count are required")
    now=datetime.now(timezone.utc).isoformat()
    eid="EXP-"+uuid.uuid4().hex.upper()
    digest=canonical_hash(parameters)
    initialize(conn)
    conn.execute("""INSERT INTO research_experiments VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'PROPOSED',0,?,?)""",
      (eid,strategy_version,digest,hypothesis,reason,expected_improvement,
       json.dumps(parameters,sort_keys=True,separators=(",",":")),development_period,
       experiment_count,failure_conditions,acceptance_criteria,rejection_criteria,now,now))
    return {"experiment_id":eid,"configuration_hash":digest,"strategy_version":strategy_version,"status":"PROPOSED"}

def decide(conn: sqlite3.Connection, *, experiment_id: str, decision: str,
           reviewer: str, evidence: dict, note: str="") -> None:
    decision=decision.upper()
    if decision not in {"ACCEPTED","REJECTED","INVALIDATED"}:
        raise ValueError("Invalid research decision")
    if not reviewer.strip() or not isinstance(evidence,dict) or not evidence:
        raise ValueError("Independent reviewer and evidence are required")
    initialize(conn)
    row=conn.execute("SELECT status FROM research_experiments WHERE experiment_id=?",(experiment_id,)).fetchone()
    if row is None: raise KeyError(experiment_id)
    if row[0] in {"ACCEPTED","REJECTED","INVALIDATED"}: raise ValueError("Terminal experiment decisions are immutable")
    digest=canonical_hash(evidence); now=datetime.now(timezone.utc).isoformat()
    conn.execute("INSERT INTO research_decisions VALUES(?,?,?,?,?,?,?)",
      (str(uuid.uuid4()),experiment_id,decision,reviewer,digest,note,now))
    conn.execute("UPDATE research_experiments SET status=?,updated_at=? WHERE experiment_id=?",
      (decision,now,experiment_id))

def invalidate_holdout(conn: sqlite3.Connection, *, previous_configuration_hash: str) -> int:
    initialize(conn); now=datetime.now(timezone.utc).isoformat()
    cur=conn.execute("""UPDATE research_experiments SET status='INVALIDATED',updated_at=?
      WHERE configuration_hash=? AND status='ACCEPTED'""",(now,previous_configuration_hash))
    return cur.rowcount
