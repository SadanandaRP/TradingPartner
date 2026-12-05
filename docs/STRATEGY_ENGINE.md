# Strategy engine tranche

This branch adds a deterministic, pure-Python strategy research engine fed only by FYERS historical candles.

## Implemented in this tranche
- 5-minute/15-minute candle inputs, EMA20, ATR14, RSI14, ADX14, VWAP and 20-bar relative volume.
- 3–5 candle impulse and 1–4 candle pullback concept with 25–60% retracement.
- Trigger candle body/location/previous-bar break and 2.20 ATR VWAP extension checks.
- Structural stop bounds: minimum max(ATR14, 0.45% price), maximum min(2.5 ATR14, 1.50% price), pullback extreme +/- 0.50 ATR, tick-rounded.
- Minimum 2R runway against supplied obstacle levels and remaining 0.85 ADR.
- Weighted score: regime 20, relative strength 15, structure 20, momentum 15, RVOL 10, pullback 10, liquidity 10; threshold 75.
- Phase-1 0.50% risk sizing primitive, optional available-funds/margin and participation caps.
- Profit-lock ladder: 1.55R break-even plus friction; 2R locks 1.80R; 2.5R locks 2.15R; >=3R trails peak minus 0.45R; cap 10R.
- FYERS historical REST adapter; no demo fallback and no synthetic candle repair.

## Explicit limitations
- Scanner universe remains limited to configured symbols unless an approved instrument master and sector/ISIN map are supplied.
- Relative strength, liquidity scores, obstacle levels, ADR and opening range must be populated from validated historical/reference datasets; this tranche accepts these as explicit inputs and does not invent them.
- The signal function is research-only and is not wired to automatic paper entries, stop modification, or broker execution.
- Full 20-session/75-bar integrity, exchange holiday calendar, portfolio FHS/bootstrap, walk-forward/locked holdout, transaction-cost calibration, daily loss ledger and EOD orchestration remain separate gates.
- All broker order submission stays disabled. Do not interpret a signal as a recommendation to trade.


CI note: the first workflow run exposed two pre-existing integration issues in the Phase-1 risk and Decimal limit paths; fixes were committed afterward. Re-run CI on the latest branch head before merging.
