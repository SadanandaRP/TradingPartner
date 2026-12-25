# Bucket-Based Candle Construction Architecture

## Ownership

`services/fyers_data_socket.py` owns the live candle builder. Socket message callbacks and their bounded message queues remain the transport/ingestion mechanism; they do not enqueue individual 1m candle events into a separate 5m/15m state machine.

The active candle-construction design is bucket-based. There is no separate event-driven candle aggregation worker or `services/candle_aggregation.py` module.

## Construction sequence

1. FYERS socket ticks update the protected socket-owned 1m candle buckets.
2. The 1m finalizer marks an elapsed row complete only when its observed source coverage is valid.
3. The 5m builder groups completed socket 1m rows by their 300-second wall-clock bucket. It requires the exact five expected minute timestamps, completed rows, valid minute coverage, and a closed 5m interval. No missing minute is synthesized.
4. The 5m builder uses the existing bucket-scoped cumulative-volume observation. Invalid, missing, or reset volume evidence remains explicitly invalid; it is not replaced with a guessed volume.
5. Completed 5m output is published through the bounded, non-blocking Candle Store writer.
6. The 15m builder reads committed, completed 5m rows back from Candle Store. It groups by 900-second wall-clock bucket and requires the exact three expected 5m timestamps. It does not construct 15m from an uncommitted private 5m cache.
7. Completed 15m output is published through the same bounded Candle Store interface.
8. A separate read-only validation worker checks the resulting 1m/5m/15m source chain after the builder publishes its outputs.

## Historical warm-up and live handoff

1. The startup-owned `services/scanner_history_preload.py` worker fetches validated 5m provider history through `services/fyers_history.py`.
2. The history adapter normalizes timestamps/OHLCV, rejects malformed or conflicting rows, and persists the canonical history window to SQLite. The preload reads that persisted candle set back before publishing it.
3. Valid completed provider 5m rows are published through `publish_completed_from_history` with `FYERS_HISTORY_BOOTSTRAP` provenance. The preload derives historical 15m candles only from exact, contiguous triples of 5m timestamps and publishes those through the same history-only API.
4. The preload waits for Candle Store publication receipts and confirms submitted timestamps are readable. History rows never masquerade as socket-observed candles and never overwrite socket-built rows.
5. Historical continuity is checked against the regular NSE session grid (09:15–15:30): 75 expected 5m intervals and 25 expected 15m intervals per observed full session. Missing intervals, including session-open/session-close gaps, remain unresolved; no zero-volume or synthetic candle is inserted. An unresolved gap prevents that symbol's history readiness and rolling-indicator seed from being marked READY.
6. During the current session, the scanner consumes the merged Candle Store series so the provider-history-to-socket-built handoff is checked for timestamp continuity. Current-session readiness separately requires fresh socket-built 5m and 15m candles from the active feed generation. A recent provider-history 15m candle cannot satisfy the live 15m construction milestone.
7. Per-symbol scanner readiness reconciles the preload snapshot and rolling-indicator snapshot at read time. It requires both valid historical session continuity/rolling seed and a READY, generation-synchronized rolling-indicator result. Missing preload evidence or pending rolling work remains WAITING; failed history/seed evidence is FAIL. These are per-symbol stages and do not become a global all-symbol gate.
8. The Data Feed Quality readiness table displays all eight required stages: 5m integrity/freshness, 15m integrity/freshness, session volume provenance, 20-session volume baseline, historical session continuity, and rolling-indicator history synchronization. The displayed READY result is derived from all eight PASS statuses.
## Retry and correction behavior

The candle builder runs non-overlapping ordered passes. New completed 1m boundaries trigger a pass; a bounded retry scan revisits closed buckets whose derived output is missing or incomplete. Recent buckets are rechecked to allow late source corrections. Older completed buckets are not repeatedly rescanned without a reason.

The 15m builder can only advance after the 5m output is committed in Candle Store. If the asynchronous store writer has not committed a 5m bucket yet, the 15m builder waits; a later bucket retry checks it again.

## Concurrency and safety

- The FYERS callback remains enqueue-only; price/depth message processing stays isolated from candle construction.
- The protected socket, tick parsing, tick update path and 1m candle construction are unchanged by this restoration.
- The bucket builder uses its own pass/build serialization and per-symbol construction locks; it does not add work to the socket callback.
- Candle Store publication is bounded and non-blocking. The builder does not wait for the store writer or acquire its internal lock.
- Rolling indicators, scanner preparation, integrity checks and diagnostics consume detached Candle Store reads. They do not mutate the store or access private socket candle state.
- Forming candles are not published as completed. Gaps remain visible. Synthetic candles are prohibited.
- A per-symbol bucket failure is diagnostic for that symbol; it does not become a global symbol-count gate.

## Diagnostic contract

The dashboard reports the builder mode as `BUCKET_BASED`, the current ordered pass stage, per-timeframe symbol progress, the source timestamps observed for each closed bucket, missing/unconfirmed/forming source intervals, and the independent Candle Store publication acknowledgement. It does not report event-queue depth, sequential event acceptance, or event-driven worker state.
