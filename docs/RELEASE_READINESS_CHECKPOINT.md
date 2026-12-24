# TradingPartner Release Readiness Checkpoint

Last updated: 2026-12-25 (IST)
Working branch: `main`
Baseline HEAD inspected: `514e90850a7278ba98a02df6377a536f7534407a`

## Purpose and recovery rule

This file is the durable recovery point for the end-to-end release-readiness audit. On every resume:
1. Read this file and inspect the current `main` HEAD.
2. Compare the HEAD with the baseline and the latest recorded checkpoint.
3. Verify each claimed fix against source and commit history.
4. Resume from the first incomplete work item; do not repeat completed work.
5. Update this file after each meaningful completed work unit.

This checkpoint records current evidence; it does not claim the application is ready.

## User-approved constraints — do not reinterpret

- Work directly on `main`; do not create feature branches.
- Maximum open positions remains **2**. No increase without explicit user instruction.
- Paper-only execution; `PAPER_ONLY=true`; live order placement remains disabled.
- FYERS remains read-only.
- 4x MIS is a simulation ceiling, not proof of broker/exchange margin approval.
- Preserve the existing WebSocket path, socket locks, tick processing, bucket-based candle construction, rolling index, and data-feed architecture. Do not modify these unless the user explicitly authorizes it.
- No synthetic candles; forming candles are not completed candles.
- Keep socket callbacks isolated from aggregation, REST, and validation work.
- Do not reintroduce unwanted history bootstrap/backfill into the live workflow.
- Do not run tests or initiate test workflows until the user explicitly authorizes testing. CI runs automatically triggered by prior commits are not user authorization to initiate further tests.
- Never report a fix, test result, or release gate as complete without direct evidence.

## Architecture map to audit

### 10 layers
1. Startup and configuration
2. FYERS live feed
3. Candle construction
4. Canonical Candle Store
5. Rolling indicators
6. Data Feed Quality
7. Strategy scanner
8. Paper execution
9. Guardian and risk governance
10. Dashboard, API, and audit

### 18 operational stages
1. Startup
2. Pre-market
3. FYERS connection
4. Market watch
5. Candle construction
6. Candle Store publication
7. Rolling indicators
8. Feed-quality gate
9. Scanner preparation
10. Market regime
11. Strategy evaluation
12. Independent validation
13. Paper preflight
14. Position creation
15. Guardian
16. Close and accounting
17. Research and diagnostics (separate from execution authority)
18. Shutdown and recovery

### Protected data path
FYERS WebSocket ticks -> completed 1m -> completed 5m -> completed 15m -> canonical Candle Store -> rolling indicators -> scanner -> execution policy -> paper broker -> guardian.

## Baseline repository state

- Current inspected `main` HEAD: `514e90850a7278ba98a02df6377a536f7534407a`.
- Parent: `370bd220c7c5dfb3503dc2506af70f984e771ca1`.
- Prior parent: `61139c4e0b722b01ccc3028dfbd1bbb9f5e6d8f3`.
- Recursive tree: 274 entries; not truncated.
- Recent assistant-authored commits on `main`:
  - `370bd220c7c5dfb3503dc2506af70f984e771ca1`: normalize EMA inputs before Decimal calculations.
  - `514e90850a7278ba98a02df6377a536f7534407a`: use canonical Candle Store generation for scanner-preparation cache.
- These changes still require source-level review and successful verification; commit presence alone is not proof they are correct.

## Latest automatically triggered CI evidence

Workflow run: `51654667627` (run #4484), job `159668981325`, commit `514e90850a7278ba98a02df6377a536f7534407a`.

- Python syntax check: passed.
- Dashboard JavaScript syntax check: passed.
- Focused paper MIS and execution regression tests: passed.
- Full automated test step: failed.
- Summary: **31 failed, 1007 passed**.
- This CI run was automatically triggered by a prior commit. No manual test command was initiated as part of this checkpoint.
- Failing groups include:
  - Candle/socket contract and diagnostics tests in `tests/test_fyers_data_socket.py`.
  - FYERS history dispatch timestamp and history scheduling/cache contract tests in `tests/test_fyers_history_integrity.py`.
  - Final paper security-control master availability and entry evidence.
  - Paper readiness status contract.
  - Legacy socket helper expectation `_rebuild_derived_candles`.
  - Two-position broker regression fixture blocked by unavailable open-position mark.
  - Rolling-indicator readiness contract.
  - Scanner preparation per-symbol/global-gate contract.
- Treat each failure as an investigation item, not automatically as a production defect. Determine whether source behavior, test fixture, stale test expectation, or a genuine regression is responsible.
- In particular, do not modify protected socket/candle code to satisfy a test without explicit user authorization.

## Current status

- Overall application readiness: **NOT ESTABLISHED**.
- Syntax: latest CI syntax checks passed; whole-project readiness still not established.
- Automated regression: latest CI failed (31 failures, 1007 passes).
- Manual tests: not authorized; do not run.
- Full layer-by-layer audit: pending.
- Root-cause triage of CI failures: pending.
- Dashboard/API end-to-end verification: pending.
- Final release gates: pending.

## Next work sequence

1. Inspect and review the two most recent commits and their affected call sites.
2. Read the architecture, candle aggregation, scanner policy, release gate, and existing layer-validation documents; reconcile them with source.
3. Audit non-protected layers and trace each stage end to end.
4. Triage the 31 CI failures against current source and intended contracts without changing protected areas.
5. Review paper broker, risk, security controls, guardian, reconciliation, and accounting; preserve max 2 positions and paper-only mode.
6. Review dashboard/API synchronization and diagnostic truthfulness.
7. Fix only verified defects within authorized boundaries; commit each completed unit to `main` and update this checkpoint.
8. Ask the user before initiating any test execution.
9. After explicit test authorization, run the appropriate verification, resolve failures, and repeat until release gates pass.
10. Report any externally untestable conditions (for example live FYERS connectivity, exchange/broker margin, live market behavior) as limitations, not as verified.

## Change log

- 2026-12-25: Created initial durable checkpoint from the inspected `main` HEAD and latest available CI evidence.
