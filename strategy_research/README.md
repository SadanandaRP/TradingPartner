# Strategy Research & Enhancement

A separate, research-only workspace. It has its own API, page, worker state and report payload. It does not start, stop, or call the live scanner, Data Feed, WebSocket, rolling candle worker, paper guardian, or paper broker.

## Access
- Page: `/api/strategy-research/page`
- Status: `GET /api/strategy-research/status`
- Start: `POST /api/strategy-research/run` with `{"period":"1M"|"3M"|"6M"|"1Y"}`
- Cancel: `POST /api/strategy-research/cancel`

## Important research limits
- Periods target approximately 20/60/120/252 trading sessions. Actual provider-returned coverage is reported per symbol; no missing candles are synthesized.
- Uses current configured WATCHLIST across the historical period. Point-in-time historical index membership is not available, so survivorship bias remains.
- Reuses the shared point-in-time `evaluate_setup` replay and existing historical trade simulator. It is **not** yet a full reproduction of the latest production scanner's Data Feed preparation, synchronized cross-sectional ranking, paper-entry contract, or production paper-guardian trailing-stop lifecycle.
- Historical bid/ask, depth, breadth and intraday VIX are unavailable.
- Recommendations are not automatically applied. The initial recommendation layer deliberately withholds threshold advice below 30 closed trades.
- Worker checks the existing safe research-window guard before and during data loading. It uses shared FYERS REST history calls and therefore yields to shared quota controls. Run only when the NSE research window is open for background work.
- This page has no order placement, paper-entry, or position-management capability.

## Validation
Run the project's normal test suite and add integration tests against a local FYERS history fixture before relying on results. This GitHub-only implementation has not been executed in the user's Windows working tree.
