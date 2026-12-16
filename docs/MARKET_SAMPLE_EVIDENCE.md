# Local market-sample evidence

TradingPartner can capture point-in-time FYERS market data used by research and scanner diagnostics. Samples are stored locally under `data/market_samples` by default:
- `history/YYYY-MM-DD.jsonl`: validated provider-history candle samples;
- `scans/YYYY-MM-DD.jsonl`: scanner input/output and per-symbol decision samples.

Each JSONL record carries schema/version and capture metadata. The sample corpus is diagnostic evidence; it is not a substitute for the canonical SQLite candle cache, an exchange feed archive, or a licensed research dataset.

## Safety and handling

- Capture is best-effort and must not block or change scan decisions, paper entries, kill switches or socket connectivity.
- Preserve provider/cache provenance and validation outcome. Provider history must not be labelled as current-session WebSocket-built candles.
- Files are local-only and ignored by Git. Do not commit or publish them; follow the applicable market-data licence.
- Do not capture credentials, access tokens, OAuth codes or broker order payloads.
- Treat the corpus as immutable raw evidence. Create derived datasets separately and review point-in-time correctness before research use.

## Location

Set `TRADINGPARTNER_SAMPLE_DIR` to override the default `data/market_samples` path.
