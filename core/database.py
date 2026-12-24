import sqlite3
from pathlib import Path
from core.config import settings


class ClosingSQLiteConnection(sqlite3.Connection):
    """Preserve sqlite transaction semantics and close on context exit."""

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


def connect():
    Path(settings.database_path).parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(settings.database_path,timeout=10,isolation_level=None,
                      factory=ClosingSQLiteConnection)
    db.row_factory=sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA busy_timeout=10000")
    return db

def initialize_database():
    with connect() as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT UNIQUE,event_type TEXT,payload TEXT,previous_hash TEXT,entry_hash TEXT,created_at TEXT);
        CREATE TABLE IF NOT EXISTS positions(position_id TEXT PRIMARY KEY,symbol TEXT,side TEXT,quantity INTEGER,entry_price TEXT,stop_loss TEXT,target_price TEXT,status TEXT,opened_at TEXT,closed_at TEXT,exit_price TEXT,gross_pnl TEXT,net_pnl TEXT);
        CREATE TABLE IF NOT EXISTS experiments(experiment_id TEXT PRIMARY KEY,strategy_version TEXT,hypothesis TEXT,parameters_json TEXT,development_period TEXT,experiment_count INTEGER,status TEXT,created_at TEXT);
        CREATE TABLE IF NOT EXISTS app_state(key TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE IF NOT EXISTS scanner_history_cache (symbol TEXT NOT NULL, resolution TEXT NOT NULL, days INTEGER NOT NULL, end_date TEXT NOT NULL, candles_json TEXT NOT NULL, saved_at_epoch REAL NOT NULL, PRIMARY KEY(symbol,resolution,days,end_date));
        CREATE TABLE IF NOT EXISTS scanner_history_candles (symbol TEXT NOT NULL, resolution TEXT NOT NULL, timestamp INTEGER NOT NULL, open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT NOT NULL, saved_at_epoch REAL NOT NULL, PRIMARY KEY(symbol,resolution,timestamp));
        """)
        existing={r["name"] for r in db.execute("PRAGMA table_info(positions)")}
        migrations={
          "initial_stop_loss":"TEXT",
          "peak_r":"TEXT NOT NULL DEFAULT '0'",
          "last_managed_at":"TEXT",
          "strategy_managed":"INTEGER NOT NULL DEFAULT 0",
          "tick_size":"TEXT",
          "costs_json":"TEXT",
          "mfe_r":"TEXT NOT NULL DEFAULT '0'",
          "mae_r":"TEXT NOT NULL DEFAULT '0'",
          "realised_r":"TEXT",
          "profit_given_back_r":"TEXT",
          "excursion_json":"TEXT NOT NULL DEFAULT '{}'",
          "entry_spread_pct":"TEXT",
          "stop_slippage_multiplier":"TEXT",
          "entry_liquidity_mode":"TEXT",
          "mis_leverage_factor":"TEXT NOT NULL DEFAULT '1.00'",
          "observed_exit_price":"TEXT",
          "modeled_exit_slippage_per_share":"TEXT",
          "exit_liquidity_mode":"TEXT",
          "exit_reason":"TEXT",
        }
        for name,definition in migrations.items():
            if name not in existing:
                db.execute(f"ALTER TABLE positions ADD COLUMN {name} {definition}")
