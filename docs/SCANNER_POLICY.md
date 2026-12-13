# Scanner policy module

Adds a strict HTTPS instrument-master fetcher with TLS verification and redirect rejection, configurable schema validation, NSE_CM segment filtering, tick-size validation, relative active-count anomaly gate, trailing-20-session candle completeness gate, and deterministic candidate ranking primitives.

Operational caveats:
- The official FYERS CSV schema must be confirmed against the licensed current feed. The default required columns are a conservative contract and may need a documented versioned schema update.
- The session date is supplied by the scheduler; this module does not independently establish an NSE trading date.
- A licensed historical dataset, provenance manifest, and authoritative NSE session calendar are required. This module does not create candles or fetch unlicensed history.
- Candidate screening requires caller-supplied validated fields and is not connected to the current demo quote feed.


## Partial-universe scanning

The scanner is availability-driven. It scans every configured symbol that has valid active instrument metadata and clean, sufficiently complete data for the strategy. A missing, stale, inactive, or invalid symbol is recorded as an individual skip; it does not fail the scan or prevent other clean symbols from being evaluated. Scan validation completeness applies to candidates that actually entered ranking, not to every configured watchlist member. Breadth coverage remains an execution-context control and may keep paper entries in research-only status; it does not stop stock scanning. No candle gaps are synthesized and scanner-triggered recovery remains disabled.
