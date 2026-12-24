# Event-driven 5m / 15m candle aggregation

## Ownership

- The existing FYERS socket callback, tick parsing, 1m candle construction, 1m completion rules, and 1m cache remain the source path. This change does not add a socket or alter tick-to-1m construction.
- `services/candle_aggregation.py` owns all live 5m and 15m aggregation.
- `services/candle_store.py` remains the canonical committed candle read model for downstream consumers.
- The existing validation worker is diagnostic-only. It does not build or repair candles.

## Live flow

1. The existing 1m finalizer marks only elapsed, coverage-valid 1m rows complete.
2. The post-construction handoff copies each completed 1m row, its feed generation, and the associated 5m cumulative-volume evidence.
3. The 1m row is submitted to Candle Store and independently sent to the bounded aggregation event queue. Both producer operations are non-blocking; neither waits for a Candle Store lock.
4. One dedicated aggregation worker consumes completed 1m events in per-symbol timestamp order and maintains a small 5m accumulator.
5. A 5m candle is produced only from the exact five completed, coverage-valid 1m constituents for its exchange-aligned interval. Its output is submitted to Candle Store.
6. The aggregator waits until that 5m row is visible as a committed Candle Store row before passing it to the 15m accumulator.
7. A 15m candle is produced only from three consecutive committed, completed, socket-derived 5m rows. It is then submitted to Candle Store.
8. Rolling indicators, scanner preparation, integrity checks, and other downstream consumers continue to read Candle Store, not the aggregator's in-memory state.

## Validity and failure behavior

- Interval alignment is still required; repeated scans over all cached rows to discover buckets have been removed. Alignment is used only to initialize and validate each small sequential accumulator.
- Forming candles are not published as completed candles.
- Missing, invalid, duplicate-conflicting, or out-of-order constituents block that aggregate. No synthetic candle is created.
- A repeated identical 1m event is idempotent. A conflicting revision of an already completed 1m timestamp is rejected and reported.
- The 5m volume evidence collected by the existing socket-side observation logic is carried as detached metadata. The aggregation worker does not read or modify socket volume state.
- Queue overflow is latched in aggregation diagnostics. Periodic revision-based Candle Store reconciliation recovers missed events from committed 1m rows; unaccepted 1m store submissions are retried by the existing finalizer handoff.
- The 15m accumulator consumes only committed 5m Candle Store rows; it never reads ticks or reconstructs 5m independently.
- Candle Store publication is asynchronous. The aggregation worker tracks pending publications and waits for commit visibility before advancing the 5m-to-15m dependency.
- Feed-generation fencing prevents rows from an earlier socket generation from being combined with the current generation.

## Lock and worker boundaries

- Socket callbacks and the 1m construction path do not acquire the aggregation lock or wait for the Candle Store writer.
- The aggregation worker owns its own state lock. It may perform short read-only Candle Store reads to confirm 5m commits and reconcile missed 1m events; these operations are isolated from socket callbacks and 1m construction.
- Candle Store writes remain bounded queue submissions. Its writer owns the store lock and commits independently.
- Read-only candle validation runs on a separate diagnostic worker. Waiting for store queue drain is confined to that diagnostic worker.

## Removed legacy construction path

The repeated derived-timeframe scan/rebuild path was removed from `services/fyers_data_socket.py`, including the old 5m/15m aggregate-from-cache routines, derived-cache writer, per-symbol rebuild wrappers, and 5-second derived-work retry scan. The read-only source-chain diagnostic remains separate from construction.

## Operational diagnostics

The socket snapshot now includes `candle_aggregation` with worker health, queue depth, overflow latch, pending publications, 5m/15m committed counts, per-symbol last timestamps, blockers, and the declared dependency sources. The existing Candle Store publication chain remains the authority for confirming that an output was committed.

## Verification status

No test suite or live-market run is performed as part of this change. Runtime validation must confirm worker startup, queue health, exact 1m → committed 5m → committed 15m sequencing, generation fencing, and publication acknowledgements before the new pipeline is considered operationally ready.
