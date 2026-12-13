# Architecture

TradingPartner is a local-first modular monolith:

browser UI -> FastAPI routers -> domain services -> SQLite WAL event journal.

## Live market-data flow

1. One FYERS read-only Data Socket receives SymbolUpdate and depth observations.
2. Socket callbacks enqueue immutable messages; the event worker updates quote state and observed 1-minute candles.
3. One dedicated candle-builder worker performs universe-wide passes in strict order: audit all 1m symbols, build all 5m symbols from observed 1m rows, then build all 15m symbols from 5m rows.
4. Missing source intervals remain visible. No synthetic candles are created, and candle gaps do not independently stop the scanner.
5. There is no separate all-universe startup candle-history bootstrap worker. Scanner and research workflows request historical context on demand through the shared FYERS REST budget. Provider history is kept provenance-tagged and separate from socket-built candles.

The event-ingestion worker and the candle-builder worker have different responsibilities. Candle construction itself has one owner and is not parallelized.

## Background services

- Research scanner: scheduled, single-flight scan and paper-entry governance.
- Paper guardian: monitors locally simulated positions.
- Pre-market intelligence: read-only research.
- Deferred research scheduler: queues heavy validation and missed-trade audits until the post-market window.

## Safety boundary

The browser cannot submit broker orders. FYERS access is read-only. Paper positions are local simulations. Live order placement is hard-disabled. Entry authorization remains fail-closed when market data, risk, session, clock, instrument, journal or governance checks are not satisfied.

A local SQLite journal does not provide distributed fencing, independent approval, broker reconciliation or disaster recovery. Historical REST access does not imply live-data recovery or fill simulation.
