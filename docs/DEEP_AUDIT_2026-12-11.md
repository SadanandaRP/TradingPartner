# TradingPartner Deep Audit — 2026-12-11

## Scope and evidence

Audited the `main` branch at commit `7eb13db4dad3f98271744779fd05232b26e720f5` (latest commit visible during this audit). Inspected the README, FYERS market-data adapter, history adapter, socket pipeline, candle bootstrap worker, scanner preparation path, selected regression tests, and the latest GitHub Actions run.

This is a source-level and CI-log audit. It is not a local Windows runtime test, live FYERS API conformance certification, or a full repository-wide dead-code analysis.

## Current verification result

Latest push workflow: **FAIL** — 857 passed, 5 failed, 107.94 seconds.

Failing tests:
1. `tests/test_fyers_data_socket.py::test_strategy_history_uses_validated_local_session_bars` — expected candle count 900, observed 250.
2. `tests/test_fyers_history_integrity.py::test_stale_socket_refresh_preserves_cached_current_session_opening_prefix` — actual retained rows differ from expected rows.
3. `tests/test_fyers_history_integrity.py::test_confirmed_5m_gap_triggers_one_bounded_1m_backfill_and_rebuild` — recovery returned false.
4. `tests/test_scanner_regressions.py::test_candidate_15m_snapshot_uses_per_symbol_observation_time` — test patches `strategy_15m_snapshot`, which is not present in `routers.strategy`; implementation now calls `strategy_candle_bundle`.
5. `tests/test_stock_universe_config.py::test_dashboard_universe_panels_do_not_use_a_hardcoded_50_fallback` — expected `stock-universe-sync-2` marker is absent from `static/index.html`.

Do not treat the current main branch as regression-clean until these failures are resolved and the full suite passes.

## Architecture observed

- Configured equities are selected from the maintained NIFTY 50 roster using `STOCK_UNIVERSE_SIZE`; NIFTY 50 and India VIX index feeds are additional instruments.
- One FYERS Data Socket supplies live observations. The callback enqueues messages to bounded FIFO shards; per-symbol processing constructs local 1-minute candles and derives local 5-minute/15-minute candles.
- Historical provider candles are stored separately from live tick-built candles.
- The bootstrap worker loads 1m, 5m and 15m historical context. The 5m bootstrap uses three bounded windows (8, 8 and 4 calendar days) per equity in the inspected implementation.
- Targeted 1m gap recovery is attempted only when provider 5m history confirms an incomplete local 5m aggregate.
- Entry authorization is intended to fail closed when data is stale, incomplete, recovering or otherwise invalid. Live broker order placement remains hard-disabled.

## Confirmed issues / risks

### A. Reconnect recovery is not end-to-end

The socket's `_recover_history_after_connect()` explicitly handles transport recovery and does not fan out history requests or repair gaps. It preserves a latched reconnect-gap state. The targeted gap-recovery helper exists in the history adapter, but the inspected reconnect callback does not orchestrate it across the affected universe.

**Impact:** an SDK-managed reconnect can restore transport while the feed remains degraded pending a fresh feed generation/bootstrap. This is safer than silently trusting missing data, but it is not the complete automatic same-process recovery flow described in the architecture discussion.

**Action:** implement only after a focused design/test pass: outage interval capture, per-symbol gap inventory, quota-budgeted targeted recovery, canonical 1m merge, local 5m/15m rebuild, generation/volume provenance checks, and all-required-symbol readiness before releasing the recovery gate.

### B. Bootstrap request progress can undercount an expanded 1m request

The 1m loader first requests a two-day window and may issue a second, wider request when fewer than two completed sessions are found. The progress counter increments one completed request for the 1m task regardless of whether one or two actual History calls were made. The planned request count is based on the normal 1m + three 5m windows + 15m pattern.

**Impact:** displayed planned/completed request telemetry can under-report actual REST requests on the expanded 1m path. This is a telemetry/accounting defect; it does not itself prove an API quota violation.

**Action:** count actual calls at the shared REST request boundary, not by logical timeframe task. Keep per-endpoint and total counters sourced from the same request event ledger.

### C. Rate-limit handling is not fully provider-aware

The shared in-process limiter and cooldown are present. The inspected cooldown parser reads dictionary fields such as `retry_after` / `Retry-After`, but no verified path was found that extracts actual HTTP response headers from SDK exceptions/responses. The limiter is process-local, so multiple app processes do not share one account-wide budget.

**Impact:** provider-directed backoff and cross-process quota coordination are not proven. SDK error strings may still be recognized, but that is not equivalent to reliably honoring response headers.

**Action:** capture safe response metadata at the HTTP/SDK boundary where available; handle both structured response errors and SDK exceptions; enforce a daily account budget with a single process/coordination boundary. Never log tokens or request headers.

### D. Documentation and tests are not fully synchronized

The README describes REST history as bootstrap/recovery and mentions reconnect backfill. The socket implementation's reconnect helper is transport-only, while targeted recovery is a separate helper. The current test suite also contains stale assumptions about scanner helper names and frontend version markers.

**Impact:** a reader can infer that automatic reconnect recovery is more complete than the code currently demonstrates; stale tests obscure real regressions.

**Action:** keep architecture documentation explicit about implemented versus planned behavior and update tests to assert the current public/internal contract rather than obsolete helper names or cache markers.

## REST request accounting — correct interpretation

The bootstrap is not a fixed “50 calls” operation. For each equity, the normal path is approximately:
- 1m: 1 History request (possibly 2 if the expanded session window is needed);
- 5m: 3 bounded History requests;
- 15m: 1 History request.

Thus the normal planned baseline is approximately **5 History requests per equity** (about 250 for 50 equities), with possible additional calls for expanded 1m history, retries, cache misses, or recovery. Actual calls must be measured from request telemetry. This excludes other REST endpoints such as Quotes and Depth.

A socket disconnect does not inherently require one REST request per symbol. Recovery should inspect unique missing intervals and request only necessary data, subject to the shared budget. The current code does not yet prove this full reconnect orchestration.

## Dead-code cleanup status

No source files or functions were deleted during this audit. The available repository inspection did not provide a complete file tree or repository-wide reference index, so a claim that a function is unused would be unsafe. Deletion is deferred until imports, dynamic route registration, plugin hooks, tests, and runtime references can all be checked. This avoids removing code that is loaded dynamically or indirectly.

## Safe next sequence

1. Fix and understand the five CI failures; do not mask them by weakening assertions.
2. Correct bootstrap request telemetry at the actual REST call boundary.
3. Add tests for SDK exception rate limits, Retry-After extraction, daily quota pause, and process-local limiter limitations.
4. Complete same-process reconnect recovery with bounded quota-aware repair and fail-closed tests.
5. Run the full readiness suite and scanner performance checks; record exact commit and results.
6. Only then perform repository-wide dead-code removal with reference evidence and regression coverage.

## Safety invariants to preserve

- `APP_ENV=LOCAL_DEV_ONLY`
- `PAPER_ONLY=true`
- `LIVE_ORDER_PLACEMENT_ENABLED=false`
- FYERS remains read-only.
- No synthetic candles.
- No alternate live feed or duplicate candle engine.
- No scanner/strategy redesign as part of feed reliability work.
