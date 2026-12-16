# TradingPartner strategy engine

## Role and safety boundary

The strategy engine evaluates market data and proposes research signals. It does not place broker orders and does not itself authorize a paper position. The separate paper broker performs the final serialized paper-entry checks. FYERS remains read-only and live order placement is hard-disabled.

## Market data and timeframe flow

- Configured universe: 1–50 NIFTY 50 equities (default 50), plus NIFTY 50 and India VIX index context.
- Startup preload supplies fresh 5-minute and daily provider history. The scanner reads local persisted history; historical-candle REST calls do not run inside scanner cycles.
- Current-session 1-minute candles are built from observed FYERS WebSocket ticks. Completed 1-minute candles feed completed 5-minute candles; completed 5-minute candles feed completed 15-minute candles. No synthetic candles are created.
- Strategy research uses completed 5-minute bars for entry structure and completed 15-minute bars for higher-timeframe confirmation/ADX context. Forming candles are not treated as completed.

## Indicators

The separate rolling-indicator worker publishes diagnostic snapshots:
- EMA20: 5-minute close series, SMA seed followed by EMA recurrence.
- ATR14: 5-minute true range with Wilder smoothing.
- VWAP: 5-minute typical-price/volume accumulation reset by IST session date.
- RVOL20: current 5-minute volume divided by the average of the preceding 20 completed 5-minute bars.
- ADX14: 15-minute conventional Wilder calculation. Directional movement and true range are Wilder-smoothed before DI/DX; ADX is seeded and smoothed from DX.

The indicator worker is asynchronous, consumes detached completed-candle snapshots, and reads history from local preload storage. It does not call FYERS or block the socket. A WARMING/ERROR snapshot is not a valid numeric signal; indicator status does not bypass scanner or paper-entry gates.

## Scanner and paper workflow

The scanner runs on a 300-second cadence and evaluates each symbol with its own diagnostics. It records signals, watchlist-only candidates and skip/rejection reasons. A research signal is not an instruction to trade.

A separate paper-entry authority validates the final FYERS quote/source/freshness, market session, kill switch, portfolio capacity, duplicate prevention and risk constraints before persisting a simulated position. The paper guardian manages only strategy-managed paper positions and uses fresh executable quote/depth data. No broker order is submitted.

## Current Phase-1 paper risk limits

Source: `services/paper_risk_config.py` and the paper broker.

| Control | Current code value |
|---|---:|
| Risk per trade | 2.00% of configured paper equity |
| Daily loss limit | 6.00% |
| Combined active stop-risk limit | 4.00% |
| Maximum open positions | 2 |
| Maximum daily losses | 3 |
| Cash utilization cap | 98% |
| Participation cap | 2% |
| Minimum reward/risk | 2.00R |
| Starting capital | Required from `PAPER_STARTING_CAPITAL`; no silent default |

The legacy maximum-stop-distance constant is retained for compatibility and is not an active fixed stop-distance cap in the current paper sizing policy. Cash-funded sizing is 1×. Broker MIS leverage and 3×/4× buying power are not simulated.

## Research and validation boundaries

Backtest/replay, outcome analysis, walk-forward and portfolio-stress utilities are research tools with input/data limitations. A passing software test suite, a signal count, a paper result or a release checklist does not establish profitability or production readiness. Preserve the current strategy/risk baseline while collecting evidence; parameter changes require a separately versioned and reviewed experiment.
