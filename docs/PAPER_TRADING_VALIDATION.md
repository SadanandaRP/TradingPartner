# Paper-trading validation plan

This plan validates the local paper workflow. It does not enable broker orders, alter strategy parameters or manufacture performance evidence.

## Current operational contract

- FYERS is a read-only market-data source.
- Current-session candles come from the sequential WebSocket 1m -> 5m -> 15m builder; no synthetic candles.
- Startup history preload owns historical-candle REST requests. Scanner cycles read local cached history and do not issue historical-candle REST calls.
- The scanner runs every 300 seconds and produces per-symbol research decisions.
- The paper broker performs a separate serialized final validation before writing a local simulated position.
- The guardian monitors strategy-managed paper positions approximately every five seconds.
- Cash-funded sizing is 1×; current risk limits are 2% per trade, 6% daily loss, 5% weekly warning (no size reduction), 8% weekly hard halt, 4% combined active stop risk, two open positions, three daily losses, 98% cash utilization and 2% participation cap.
- `PAPER_STARTING_CAPITAL` must be explicitly configured. Live order placement remains disabled.

## Stop, trailing-stop and target behavior

- Initial stop is based on the pullback extreme plus/minus 0.5 × ATR14, subject to the strategy's minimum and maximum stop-distance checks and instrument tick rounding.
- Guardian profit-lock levels use cost-adjusted peak R: below 1.55R no lock; 1.55–2R lock 0R; 2–2.5R lock 1.80R; 2.5–3R lock 2.15R; at/above 3R lock peak R minus 0.45R, minimum 2.15R.
- A hard 2% adverse-price stop is applied. Stop improvements require at least max(0.25R, ₹0.15) and a three-second cooldown. Stops are not loosened.
- Strategy target price is calculated from available runway and stored with the paper position. The current guardian does not implement an explicit target-hit/TAKE_PROFIT close trigger. Do not count a stored target as an executed TP.
- EOD square-off is attempted from 15:12 IST and prior-session positions are handled as recovery exits when clock health is valid.
- Exits require fresh, valid FYERS executable quote/depth. A data failure is not replaced with an invented fill.

## Validation tracks

| Track | Required evidence |
|---|---|
| Startup and restart | Confirm the process lock is acquired; previous ephemeral history cache is cleared; positions, journal, risk state and operator settings remain; fresh preload status/errors are recorded per symbol. |
| FYERS and candle pipeline | Confirm read-only socket connection, fresh quote/depth, completed-candle timestamps and strict 1m -> 5m -> 15m ordering. Verify no synthetic candles and no scanner history REST dispatch. |
| Rolling indicators | Compare rolling outputs with batch calculations over the same completed candle set; verify EMA20, ATR14, VWAP, RVOL20 and Wilder ADX14; check warmup, correction rebuild, feed-generation changes and ERROR value clearing. |
| Scanner | Verify 300-second cadence, single-flight ownership, per-symbol diagnostics and complete all-symbol decision ledger. Missing one symbol must not silently drop other symbols or the missing symbol's ledger row. |
| Paper-entry authority | Trace signal -> final quote/depth -> session/clock/instrument -> kill switch/journal -> daily/consecutive/weekly risk, slots and duplicate checks -> persisted paper position. Confirm rejected candidates record explicit reasons. |\n| Weekly risk circuit breaker | Verify the ISO-week baseline is persisted, 5% warning is journaled without reducing sizing, 8% loss latches the entry halt, open-position marks include costs, restart preserves the halt, new ISO week resets it, and guardian exits remain active. |
| Guardian and exits | Verify initial stop and target are persisted; exercise long/short executable-side stop triggers, each profit-lock threshold, hard-stop behavior, tick rounding, cooldown, EOD/prior-session exits, stale/missing quote and depth, SQLite contention and one-position failure while other positions remain managed. Explicitly verify that TP is not represented as an automatic exit until its trigger exists. |
| Persistence and shutdown | Verify journal integrity and durable paper state; stop every worker; confirm the process lock remains held if any worker is still alive. |
| Evidence and reporting | Reconcile closed strategy-managed paper trades, costs, drawdown, R, MAE/MFE and session evidence from persisted records. Preserve zero-trade and insufficient-evidence sessions. |

## Automatic paper-entry policy

Automatic paper mode is an unattended local research experiment, not a calibrated production release. The scanner may create a local simulated position only after all final operational, data-quality, session, journal, kill-switch and risk gates pass. It does not require per-trade owner confirmation, but it must not bypass objective gates. It does not authorize broker orders.

## Evidence requirements

For each candidate/trade, preserve the session date, symbol, side, strategy/config identity, signal candle timestamp, quote/depth timestamps, decision and rejection reasons, quantity, stops/targets, simulated fill assumptions, itemized costs, gross/net P&L, R, MAE/MFE, exit reason and journal identity. Never record tokens or secrets.

A complete automated test suite is useful software evidence but cannot prove live-session continuity, provider permissions, realistic fills, profitability or release approval. No CI result is claimed by this document update.
