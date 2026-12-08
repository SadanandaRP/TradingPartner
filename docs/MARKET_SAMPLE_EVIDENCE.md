# Local market sample evidence

TradingPartner captures point-in-time FYERS market data used by the research scanner
and its history validation pipeline. Samples are written only to the local machine:

- `data/market_samples/history/YYYY-MM-DD.jsonl`: validated historical candle
  snapshots, including the provider/cache source, symbol, interval and requested range.
- `data/market_samples/scans/YYYY-MM-DD.jsonl`: scanner input/output snapshots,
  including live quotes, index/VIX context, daily and intraday candles, candidate
  features, validation outcomes, skip reasons, decisions and scan timings.

Each JSONL line is a self-contained record with `schema_version`, a deterministic
`sample_id`, `captured_at`, `kind`, and `payload`. Identical payloads in the same
daily file are stored once. A new scan includes its scan-start timestamp, so a
later scan remains a distinct observation even if some candles are unchanged.

## Safety and data handling

- Capture is best-effort and cannot block or change scan decisions, validation,
  paper entries, kill switches, or broker connectivity.
- Only history that has passed the history adapter's structural/OHLCV checks is
  captured as a history sample. The scan record also preserves validation failures
  and rejected/ skipped outcomes for later diagnosis.
- Captures are local-only and ignored by Git. Do not commit, publish, or share
  these files; retain them in accordance with the broker's market-data licence.
- No credentials, access tokens, or order-routing payloads are intentionally
  captured. Live order placement remains disabled.
- The store is an evidence corpus, not a training or tuning signal. Review samples
  for data quality and point-in-time correctness before changing strategy logic.

## Location override

Set `TRADINGPARTNER_SAMPLE_DIR` to a different local directory if required.
The default is `data/market_samples` under the application working directory.

## Reading the corpus

Each file is newline-delimited JSON. Process records by `kind`, `symbol`,
`resolution`, `captured_at`, and `sample_id`. Preserve the original records;
create derived datasets separately so the raw evidence remains immutable.
