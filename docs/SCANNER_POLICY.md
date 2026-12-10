# Scanner policy module

Adds a strict HTTPS instrument-master fetcher with TLS verification and redirect rejection, configurable schema validation, NSE_CM segment filtering, tick-size validation, relative active-count anomaly gate, trailing-20-session candle completeness gate, and deterministic candidate ranking primitives.

Operational caveats:
- The official FYERS CSV schema must be confirmed against the licensed current feed. The default required columns are a conservative contract and may need a documented versioned schema update.
- The session date is supplied by the scheduler; this module does not independently establish an NSE trading date.
- A licensed historical dataset, provenance manifest, and authoritative NSE session calendar are required. This module does not create candles or fetch unlicensed history.
- Candidate screening requires caller-supplied validated fields and is not connected to the current demo quote feed.
