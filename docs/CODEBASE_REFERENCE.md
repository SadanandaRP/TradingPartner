# Codebase implementation reference

Last source inventory: 2026-12-31 (IST)  
Repository: SadanandaRP/TradingPartner  
Branch: main  
Code HEAD: 52c397c7fedfcc694f7cfdcd5bb80e248cc12067

## 1. Purpose and interpretation

This document is the module-level map of the production code and the current implementation contracts. It records ownership, execution boundaries, important data flow and the exact historical replay policy currently active. It is not a line-by-line copy of source: executable code remains authoritative, and function-level details should be checked against the named source file at the recorded HEAD before changing behavior.

The repository is a local-first FastAPI modular monolith. It contains live market-data ingestion and paper trading, isolated historical research/replay, diagnostics, governance and release-evidence utilities. FYERS is a read-only provider. The local paper ledger simulates positions and does not submit broker orders. Live order placement is disabled.

## 2. High-level execution paths

### 2.1 Live market-data and paper path

app.py / FastAPI lifespan -> process lock and SQLite initialization -> FYERS OAuth/read-only connection -> socket callback/message queues -> observed 1m candles -> bucket-based 5m construction -> committed 5m Candle Store rows -> bucket-based 15m construction -> Candle Store -> rolling indicators -> scanner preparation and strategy scan -> independent scan validation and entry authority -> serialized paper broker transaction -> Quote Snapshot Store-driven guardian -> journal and analytics.

Hard boundaries:
- FYERS socket callback remains enqueue-oriented; parsing, queue workers and candle construction remain separate from callback work.
- Current-session candles are built only from observed socket ticks. No synthetic candles are created.
- 5m construction requires the exact five completed 1m constituents for a closed bucket.
- 15m construction requires the exact three committed completed 5m Candle Store constituents.
- Candle Store is the sole downstream completed-candle read model. The live builder and startup history preload are the only writer paths; consumers receive detached read-only rows.
- Quote Snapshot Store is the read model for scanner/guardian quote and depth observations. Stale feed generations are rejected/invalidated.
- Scanner signals are proposals, not entry authorization. Entry authority and the paper broker repeat independent checks; the broker serializes final account-risk and position creation in SQLite.
- Guardian monitoring is separate from entry execution. It manages open paper positions using fresh executable-side quote/depth observations and does not routinely issue REST quote/depth requests.

### 2.2 Historical replay path

routers/historical_validation.py -> services/historical_validation_worker.py -> provider history acquisition/calendar/coverage -> services/historical_validation.py per-symbol chronological signal generation -> services/historical_market_context.py regime timeline -> services/historical_strategy_engine.py setup/score/stop -> services/historical_scan_validation.py independent signal validation -> baseline directional score selection / score-only sensitivity -> services/backtest.py centralized portfolio simulation -> metrics, trade charts, post-exit observation, evidence payload.

Historical replay is research-only and does not open live paper positions or call the live paper broker. It uses historical OHLCV, not archived executable quotes/depth. Its stop, score, risk, trailing and daily regime policies are separately versioned. The live scanner, FYERS socket, live candle construction, Candle Store and live guardian are not changed by historical-only policy edits.

## 3. Current historical replay policy — v43

Source: services/historical_replay_policy.py. Policy version: historical-replay-minimum-risk-utilization-20pct-policy-v43.

### 3.1 Portfolio and capacity constants

| Constant / control | Current value or formula |
|---|---|
| Starting capital | Required from PAPER_STARTING_CAPITAL; no silent default |
| Per-trade risk | 2.00% of current marked portfolio equity |
| Daily loss limit | 6.00% |
| Maximum daily losing trades | 3 |
| Baseline position count for scaling | 2 |
| Aggregate active stop risk | 2.00% × effective replay slots |
| Weekly warning | 5.00% × effective slots / 2 |
| Weekly lock | 8.00% × effective slots / 2 |
| Peak drawdown halt | 10.00% × effective slots / 2 |
| Minimum stop distance | max(ATR14, 0.60% of entry) |
| Maximum stop distance | 1.50% of entry |
| MIS leverage ceiling | 4.00× simulated |
| Cash utilization cap | 98.00% of margin budget |
| Participation cap | 2.00% |
| Minimum risk utilization | 20.00% |
| Slippage default | ₹0.05 per share per executed side; env override HISTORICAL_SLIPPAGE_PER_SHARE |
| Maximum parallel symbol workers | 3 |

The shared position-count input is services.paper_risk_config.MAX_OPEN_POSITIONS, parsed from PAPER_MAX_OPEN_POSITIONS (default 2; any positive whole number accepted). When the simulator uses a lower effective max_slots, position-dependent replay limits use that effective count. The historical helper does not alter live paper thresholds. For one/two/three effective slots, aggregate stop-risk caps are 2/4/6%; weekly warning 2.5/5/7.5%; weekly lock 4/8/12%; peak drawdown halt 5/10/15%. Per-trade risk 2%, daily loss 6% and max daily losing trades 3 do not scale.

### 3.2 Risk utilization floor — exact calculation and ordering

The simulator computes the per-trade risk budget from the configured risk percentage and current portfolio equity. It determines the final quantity subject to risk-based quantity, margin budget/leverage and participation caps. It then computes final planned stop risk through the cost-inclusive historical stop-risk function, including modeled adverse stop fill/slippage. Utilization is:

risk_utilization_pct = final_cost_inclusive_stop_risk / individual_trade_risk_budget * 100

- Reject when utilization is strictly less than 20.00%.
- Exactly 20.00% passes.
- Greater than 20.00% passes this gate.
- The simulator never raises quantity to meet the floor.
- The aggregate active stop-risk check remains a separate subsequent portfolio constraint.
- Diagnostic rejection identifier: MINIMUM_RISK_UTILIZATION_FLOOR_NOT_MET.
- Rejection diagnostics include minimum/actual utilization, stop risk, risk budget, final quantity, risk/margin/participation quantity limits and the quantity-limiting constraint.
- This is historical-only. The live paper broker does not import or enforce this floor.

### 3.3 Directional score policy and sensitivity

| Intraday regime | Baseline minimum score |
|---|---:|
| STRONG_BULLISH | 78 |
| WEAK_BULLISH | 82 |
| STRONG_BEARISH | 80 |
| WEAK_BEARISH | 95 |

The candidate generator intentionally evaluates a score-70 superset. Each signal records minimum_score_required; the baseline worker filters by this recorded value, with a regime-map fallback if it is absent. Score-only sensitivity remains (70, 75, 80, 82) and runs separate portfolio simulations. It is not a replacement for the adaptive directional baseline.

### 3.4 Daily proxy gate

The daily NIFTY proxy is calculated from 21 completed daily rows (20 close-to-close intervals) strictly before the replay session. Return >= +1.5% is BULLISH_DAILY_PROXY; <= -1.5% is BEARISH_DAILY_PROXY; otherwise SIDEWAYS_DAILY_PROXY. Only WEAK_BULLISH intraday candidates receive this gate. Bullish and sideways pass; bearish, insufficient, missing and unknown fail closed. Other intraday regimes are unaffected. The daily proxy and gate disposition are retained in signal point-in-time evidence and diagnostics.

### 3.5 Setup, trigger and stop parameters

- 5m EMA20, ATR14, session-reset VWAP and RVOL20; 15m Wilder ADX14.
- Indicator warm-up: 40 5m bars; same-session warm-up 5 5m bars; 30 15m context bars.
- Impulse lengths: 3/4/5 bars; pullback lengths: 1/2/3/4 bars.
- Pullback retracement: 25%–60%.
- ADX14 on 15m: minimum 18.
- Trigger candle: prior-bar break, direction match, body >=50%, LONG close location >=70%, SHORT <=30%.
- VWAP: available, correct side, directional slope over 3 bars, distance <=2.20×ATR14.
- SHORT-only full trigger candle range <=1.35×ATR14; equality passes.
- Score weights: ADX momentum 25; directional relative strength 25; time-of-day RVOL 20; golden retracement 15; candle conviction/spread 15. Unknown historical spread is neutral score 50, not a fabricated market spread.
- Structural stop: LONG pullback low −0.85×ATR14; SHORT pullback high +0.85×ATR14; adverse tick rounding; minimum max(ATR14,0.60% entry); maximum 1.50%.
- Historical replay does not apply the removed 2R runway entry gate. Do not confuse this with the live paper entry's separate 2R runway rule.
- Entry window 09:45–14:45 IST; morning-only counterfactual 09:45–11:30 IST; EOD cutoff 15:12 IST.

### 3.6 Historical trailing and exits

- Initial structural stop applies from entry.
- Completed 5m close at net +0.85R may move stop to cost-aware breakeven.
- ATR trailing activates after lifetime favourable peak reaches net +1.50R.
- ATR14 Wilder trail multiplier fixed at entry from entry ADX14: weak <=20 ->1.50; strong >=25 ->2.50; otherwise 2.00.
- Protective ratchet only; minimum improvement max(0.25R, ₹0.15); a new stop becomes effective from next 5m bar.
- No fixed take-profit exit.
- Simulator processes entries for a timestamp before evaluating that bar's high/low for exits; same-bar exit does not free an entry slot at that bar's open.
- Drawdown uses completed 5m closing marks; intrabar drawdown is not observable from OHLC.

### 3.7 Historical data and worker model

- Replay periods: 1M, 3M, 6M, 1Y; evaluation ends on the last completed NSE session.
- Daily and intraday warm-up begins 60 calendar days before evaluation start.
- FYERS history chunks are limited to 364 calendar days for daily and 98 for intraday.
- Daily warm-up requires 21 prior sessions; time-of-day RVOL requires 20 prior eligible regular sessions; 15m context requires 30 completed bars.
- Calendar years, holidays and special sessions must be verified. Missing bars/sessions are never synthesized; gaps reset indicator prefixes and remain coverage diagnostics.
- At most three worker processes perform independent whole-symbol chronological signal generation. Largest symbol workloads are scheduled first; in-flight tasks are bounded to at most twice worker count; deterministic merge order is preserved. On process-pool failure partial worker results are discarded and replay is rerun sequentially.
- Parent process performs candidate ranking, portfolio simulation, trade lifecycle, risk governance and accounting.
- Historical post-exit chart observation is up to 120 minutes, capped at session close; it does not cross sessions, create bars or change trade P&L.

## 4. Production source module inventory

### Root and application
| File | Responsibility |
|---|---|
| app.py | FastAPI application, lifespan, process lock/database startup, worker orchestration, shutdown, root/dashboard/health routes |
| launch_pc_app.py | Windows/local launcher, port check, health wait and dashboard opening |
| requirements.txt | Python runtime dependencies |
| .env.example | Documented local configuration names and safe example values; never store real secrets here |

### Core infrastructure
| File | Responsibility |
|---|---|
| core/config.py | Environment/settings validation, loopback/FYERS redirect and universe-size validation |
| core/database.py | SQLite connection policy, schema initialization and WAL-backed persistent state |
| core/journal.py | Append-only hash-chained audit journal and chain verification |
| core/process_lock.py | Cross-platform single-instance process lock |
| core/concurrency.py | Bounded worker-count helper for non-live CPU-bound research |
| core/spec_controls.py | Operator-controlled specification/feature guardrails |
| core/time_utils.py | IST/time conversion, epoch normalization and timestamp helpers |

### Routers and API surface
| File | Responsibility |
|---|---|
| routers/api.py | Dashboard, quotes/depth, feed quality, paper positions, analytics, reports, kill switch, release and execution-parity APIs |
| routers/strategy.py | Configured-universe scanner, research scan, automatic paper-run, backtest/replay, outcomes, walk-forward and portfolio-stress endpoints |
| routers/historical_validation.py | Explicit historical replay period-selection endpoint |
| routers/market.py | Market session and market-intelligence endpoints |
| routers/premarket.py | Read-only pre-market status and run endpoint |

### Services — live data, candle and readiness
| File | Responsibility |
|---|---|
| services/fyers_connection.py | OAuth lifecycle, in-memory token, read-only FYERS client and bounded REST executor |
| services/fyers_data_socket.py | Single FYERS data socket, message/depth queues, observed ticks, protected 1m state, bucket-based 5m/15m builder, feed generation and diagnostics |
| services/fyers_history.py | Read-only provider history adapter, validation, cache and REST dispatch |
| services/scanner_history_preload.py | Startup-owned history preload; validated history persistence and Candle Store history publication |
| services/candle_store.py | Canonical completed-candle store, serialized writer, bounded publication, detached reads, revisions and health |
| services/quote_snapshot_store.py | Read-only detached quote/depth observations and freshness/generation handling |
| services/rolling_indicators.py | Asynchronous EMA/ATR/VWAP/RVOL/ADX from Candle Store revisions |
| services/scanner_data_preparation.py | Per-symbol completed-candle integrity, freshness, continuity, provenance and readiness stages |
| services/candle_integrity.py | Independent candle price/volume/freshness/coverage/provenance classification |
| services/candle_store_scanner_bundle.py | Read-only scanner candle bundle assembly from Candle Store |
| services/fyers_candle_recovery.py | Explicit disabled-by-default legacy provider-history cache refresh; not live builder repair |
| services/historical_candle_continuity.py | NSE-calendar-aware continuity for historical 5m series |
| services/clock_health.py | Fail-closed NTP offset, skew, round-trip and uncertainty assessment |
| services/exchange_calendar.py | Verified NSE holidays, special sessions and session schedules |
| services/startup_alignment.py | Authenticated worker scheduling at the next 5m wall-clock boundary; orchestration only |
| services/worker_health.py | Background-worker liveness, heartbeat and health reporting |
| services/quota_governor.py | Provider REST quota and WebSocket health controls |
| services/fyers_rest_telemetry.py | Durable audit of REST request attempts/outcomes/cache hits |

### Services — live scanner, strategy, entry and paper lifecycle
| File | Responsibility |
|---|---|
| services/scanner.py | Configured universe, FYERS instrument master, symbol metadata and scanner-side data access |
| services/strategy_engine.py | Deterministic live/research setup, indicators, structure, stop/runway, sizing and scoring primitives |
| services/strategy_primitives.py | Shared pure strategy calculations and reusable primitives |
| services/market_data.py | Live quote/depth adapter, symbol normalization, freshness, executable-side and REST budget validation |
| services/market_context.py | Daily return, liquidity/ADR, time-of-day RVOL, breadth and pure regime calculations |
| services/market_session.py | IST NSE session-state calculation |
| services/market_intelligence.py | Dashboard market-regime snapshot from completed provider data |
| services/regime.py | Basic regime classification helper |
| services/regime_guard.py | Persisted two-distinct-15m-bar regime hysteresis |
| services/scan_validation.py | Independent candle, indicator and setup-decision validation |
| services/entry_authority.py | Automatic paper-entry authority and local Candle Store/quote/kill-switch/health checks |
| services/execution_contract.py | Deterministic executable entry/stop/target terms; no order submission |
| services/execution_policy.py | Paper entry sizing, instrument controls, risk/margin/slot and reward-risk policy |
| services/candidate_economics.py | Cost-inclusive stop risk, net reward/risk and risk-based quantity |
| services/paper_risk_config.py | Shared live paper constants and position-count parser; historical replay imports only configured slot count |
| services/risk.py | Live paper daily/weekly/consecutive-loss/peak-drawdown and active-stop-risk governance |
| services/paper_broker.py | Serialized SQLite paper position open/close transaction; no broker order route |
| services/paper_guardian.py | Protective/trailing stop and exit decision logic for paper positions |
| services/paper_guardian_worker.py | Periodic guardian, quote-map construction and marked-equity risk sampler |
| services/execution_management_policy.py | Shared protective-stop calculations and exit trigger primitives |
| services/trading_costs.py | Itemized estimated NSE/FYERS intraday charge model |
| services/paper_performance.py | Persisted paper trade performance aggregation |
| services/trade_excursion_analytics.py | MAE/MFE and net-R excursion state and finalization |
| services/position_reconciliation.py | Pure comparison of normalized internal and broker position books; no fetch/mutation |
| services/portfolio_observations.py | Completed live 5m volume, depth/liquidity and aligned correlation observations |
| services/security_controls.py | Instrument and regulatory safety-control helpers |
| services/session_guard.py | Session/time-based safety guardrails |

### Services — historical replay and research
| File | Responsibility |
|---|---|
| services/historical_replay_policy.py | Single historical policy constants, position scaling, policy snapshot and version |
| services/historical_validation_worker.py | Replay orchestration, data acquisition/coverage, run lifecycle, baseline/sensitivity, results and charts |
| services/historical_validation.py | Point-in-time signal generation, per-symbol scheduling, diagnostics/funnels, baseline candidate records and ranking |
| services/historical_market_context.py | Historical index/VIX/breadth regime timeline and two-15m-bar confirmation |
| services/historical_strategy_engine.py | Historical setup diagnostics, score calculation, trigger filters and structural stop |
| services/historical_scan_validation.py | Independent reconstruction of historical setup decision and indicator-derived evidence |
| services/historical_indicator_state.py | Incremental EMA/ATR/VWAP/RVOL/ADX state for chronological replay |
| services/historical_indicator_parity.py | Independent parity checks between historical indicators and strategy calculations |
| services/historical_candle_continuity.py | Calendar-aware next-bar continuity checks |
| services/backtest.py | Central portfolio simulation, quantity/risk/margin/participation, stop lifecycle, exits, costs, equity and metrics |
| services/historical_trade_discriminator.py | Research-only single-feature trade-level discriminator with chronological holdout constraints |
| services/strategy_discovery.py | Independent alternative strategy-family discovery; does not call production strategy engine |
| services/walk_forward.py | Chronological fold and untouched-tail holdout validation |
| services/validation.py | Historical outcome/bootstrap/ruin diagnostics |
| services/portfolio_stress.py | Historical portfolio correlation and tail-loss stress |
| services/missed_trade_audit.py | Research-only audit of setups between scheduled scanner cycles |
| services/deferred_research_scheduler.py | Defers research workloads around live operational windows |
| services/strategy_diagnostics.py | Signal and strategy diagnostic payloads |
| services/research_scanner_worker.py | Background research scanner scheduling and per-cycle worker state |
| services/live_execution_adapter.py | Execution-adapter boundary; no live broker order placement is enabled or wired into the local paper workflow |
| services/governance.py | Experiment and governance metadata |
| services/market_sample_store.py | Local market-sample evidence capture and retrieval |
| services/premarket_intelligence.py | Pre-market research from completed daily candles; never authorizes entries |
| services/health.py | System/data health aggregation |
| services/portfolio_risk_engine.py | Independent promotion/calibration/FHS governance thresholds, not live paper-account limits |
| services/release.py | Release-gate status aggregation |
| services/release_evidence.py | Release evidence collection/validation |

### Supporting packages
| Package/file | Responsibility |
|---|---|
| execution/execution_quality.py | Execution-quality measurements |
| execution/market_impact.py | Market-impact estimates |
| execution/slippage_model.py | Slippage estimates |
| monitoring/data_quality.py | Data-quality monitoring |
| monitoring/degradation_detector.py | Degradation-state detection |
| monitoring/market_data_audit.py | Market-data audit evidence |
| monitoring/paper_session_evidence.py | Paper-session evidence capture |
| monitoring/runtime.py | Runtime monitoring aggregation |
| monitoring/strategy_health.py | Strategy-health monitoring |
| recovery/kill_switch.py | Kill-switch state and controls |
| recovery/release_rollback.py | Release rollback primitives |
| release/evidence_registry.py | Release evidence registry |
| release/paper_release_registry.py | Paper release evidence registry |
| research_governance/registry.py | Research experiment governance registry |
| risk/calibration_registry.py | Risk calibration registry |
| risk/concentration_guard.py | Concentration guardrails |
| risk/fhs_validation.py | Filtered historical simulation evidence validation |
| risk/portfolio_liquidity.py | Portfolio liquidity analysis |
| scripts/analyze_paper_evidence.py | Offline paper-evidence analysis CLI |
| scripts/paper_readiness.py | Paper-readiness acceptance runner |
| scripts/prepare_paper_release_package.py | Paper-release package scaffold generator |
| static/index.html | Dashboard document structure |
| static/app.js | Dashboard client behavior, charts, diagnostics and API integration |
| static/styles.css | Dashboard styling |

## 5. Configuration and data artifacts

- .env.example is a template only. Real credentials and local secrets remain in the untracked local .env.
- PAPER_STARTING_CAPITAL is required for paper sizing and historical replay; neither silently substitutes a capital value.
- PAPER_MAX_OPEN_POSITIONS defaults to 2 and accepts any positive whole number. The operational configured value must not be raised above 2 without explicit approval.
- STOCK_UNIVERSE_SIZE selects 1–50 equities from the maintained NIFTY 50 roster; index context is additional.
- HISTORICAL_SLIPPAGE_PER_SHARE defaults to ₹0.05 and must be finite/non-negative.
- PAPER_MAX_PEAK_DRAWDOWN_PCT controls live paper peak drawdown (default 10%, valid 1–50%); historical replay has its own position-scaled threshold based on 10% at two slots.
- data/nse_holidays.json is the local verified exchange calendar input; example files are not authoritative runtime data.
- data/fyers_instrument_master.example.csv is an example, not the live current instrument master.

## 6. Test and evidence inventory

The repository has a tests/ package with 121 Python test modules at this inventory point. The filenames group coverage around:
- Core/config/database/journal/process lock and safety.
- FYERS OAuth, socket, history cache, REST limits and telemetry.
- Candle builder/store/integrity, rolling indicators and data-feed readiness.
- Scanner, strategy, independent validation and scanner-to-paper integration.
- Paper broker, risk, guardian, position lifecycle, costs and execution realism.
- Historical replay, backtest accounting, continuity, indicator parity, outcomes, discovery and walk-forward.
- Monitoring, governance, market samples, release evidence and UI/API contracts.

A test file's presence does not establish that it passed. The latest successful CI evidence recorded before this documentation update is CI #4511 at code HEAD 456a0240f7ba33cf4c0d0d9eab51daa2d9c19d8a; it is not evidence for current HEAD 52c397c. No tests or replay were run during this documentation update.

## 7. Known verification boundaries

- Source documentation does not prove runtime behavior. Local app startup, active FYERS session, market-session soak, real-time feed recovery and UI rendering require separate evidence.
- Historical OHLC replay cannot establish actual spread, depth, queue priority, intrabar event ordering or broker fill quality.
- Historical parallel/sequential and optimized-sensitivity parity remain pending explicit replay evidence.
- Paper ledger entries are simulations; no broker order placement or broker reconciliation is performed by the local paper workflow.
- The 4× MIS multiplier is a simulation ceiling, not broker margin approval.
- Peak drawdown, daily/weekly controls and final transaction checks require operational evidence; do not claim full release readiness from source presence or old CI alone.
- Protected live FYERS socket, locks, tick processing, 1m/5m/15m candle construction and Candle Store publication must not be modified without explicit authorization.
