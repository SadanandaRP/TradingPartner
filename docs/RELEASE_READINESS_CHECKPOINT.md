# TradingPartner Release Readiness Checkpoint

Last updated: 2026-12-25 (IST)
Working branch: `main`
Baseline HEAD inspected: `514e90850a7278ba98a02df6377a536f7534407a`
Latest source HEAD verified: `cb201c2a5bda0fea109558d363ce5ca9a1c03cf6`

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
- Test execution is explicitly authorized by the user (2026-12-25). Continue using CI and regression tests; do not misrepresent automatic CI as a manually run test.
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

- Initial inspected `main` HEAD: `514e90850a7278ba98a02df6377a536f7534407a`.
- Subsequent source commits: `046682b223fcdcccd630423ecb6837215007bfc0`, `574242936f9bccf7e71340a54bf12735dc077e23`, `59d13124e6188b6845f7fa9ed8bef2c85f04479f`, `7e3627d2519e1ad2491278cf56b3cf96c922754c`, and `275e19308b60c73865b6368384db66af5088ec41`.
  - `7e3627d2519e1ad2491278cf56b3cf96c922754c`: moved manual-entry Candle Store ATR validation behind the final serialized fresh quote and final exchange-session checks. This corrects the earlier incomplete ordering change; stale quotes and a session that closes during preflight must be reported before ATR/candle readiness.
  - `275e19308b60c73865b6368384db66af5088ec41`: moved daily security-master loading/validation after initial trusted-quote and exchange-session diagnostics, while retaining the final in-transaction master identity, symbol, tick-size, and regulatory-control checks. This addresses CI #4494 where a missing/stale test master masked the intended closed-session diagnostic; CI #4495 is queued and will verify the change.
  - `59d13124e6188b6845f7fa9ed8bef2c85f04479f`: corrected the historical v22 status document, which incorrectly described 1× cash-only sizing as current; it now records the active 2-position, 4× paper MIS simulation ceiling and clarifies that broker margin eligibility is not verified.
- Parent: `370bd220c7c5dfb3503dc2506af70f984e771ca1`.
- Prior parent: `61139c4e0b722b01ccc3028dfbd1bbb9f5e6d8f3`.
- Recursive tree: 274 entries; not truncated.
- Recent assistant-authored commits on `main`:
  - `370bd220c7c5dfb3503dc2506af70f984e771ca1`: normalize EMA inputs before Decimal calculations.
  - `514e90850a7278ba98a02df6377a536f7534407a`: use canonical Candle Store generation for scanner-preparation cache.
  - `046682b223fcdcccd630423ecb6837215007bfc0`: manual paper-entry ATR readiness is evaluated after quote and exchange-session checks, preserving the Candle Store ATR requirement while reporting the first actionable market-data blocker.
  - `574242936f9bccf7e71340a54bf12735dc077e23`: scanner preparation summary now reports per-symbol READY outcomes without letting unrelated symbol failures downgrade the summary; `global_gate` and `entry_authorized` remain false.
- These changes still require source-level review and successful verification; commit presence alone is not proof they are correct.

## Latest automatically triggered CI evidence

Workflow run #4484: `51654667627`, job `159668981325`, commit `514e90850a7278ba98a02df6377a536f7534407a`.

Latest automatically triggered run #4485: `51655706603`, job `159672426189`, commit `076e5a937296a00bb7496e1c426ee3fb1172ed3d`.

Latest automatically triggered run #4500: `51658976597`, job `159683336582`, commit `cb201c2a5bda0fea109558d363ce5ca9a1c03cf6`.

- Python syntax check: passed.
- Dashboard JavaScript syntax check: passed.
- Focused paper MIS and execution regression tests: passed.
- Full automated test step: failed.
- Summary for #4484: **31 failed, 1007 passed**.
- Run #4500: Python syntax passed; dashboard JavaScript syntax passed; focused paper MIS/execution regression suite passed (the command explicitly includes `tests/test_paper_guardian_worker.py`); full automated suite failed with **29 failed, 1009 passed**. Scanner worker coverage step measured **93.29%**, below its configured 100% threshold. See [CI run #4500](https://github.com/SadanandaRP/TradingPartner/actions/runs/51658976597).
- Run #4485 also completed with failure: Python syntax passed, dashboard JavaScript syntax passed, focused paper MIS/execution regression tests passed, but the full suite failed with **31 failed, 1007 passed** and total measured coverage 93.29% against a 100% threshold.
- Run #4492: Python syntax, dashboard JavaScript syntax, and focused paper MIS/execution regression checks passed; full suite failed with **30 failed, 1008 passed**. Run #4492 does not include the latest order-of-validation fix in `7e3627d...`.
- Run #4494 (commit `79a32aeb...`, which includes `7e3627d...`): syntax checks and focused paper MIS/execution tests passed; full suite still failed with **30 failed, 1008 passed**. The final paper entry tests were masked by `FINAL_SECURITY_CONTROL_MASTER_UNAVAILABLE_OR_STALE` because the security-master gate ran before the session diagnostics. This is a source ordering defect, not grounds to bypass security controls. Commit `275e193...` moves master loading after initial quote/session diagnostics and retains the final serialized security recheck; run #4495 is pending.
- #4485 failure details were read from the CI job log. Several failures are stale/legacy contract fixtures (for example, generic `ABC` security-master keys where production master maps configured watchlist names; the removed `_rebuild_derived_candles` helper; and legacy REST/history scheduling expectations). These are not justification to weaken fail-closed security checks or modify the protected socket/candle pipeline.
- A genuine diagnostic-order defect was identified: manual paper entry checked Candle Store ATR readiness before validating the fresh quote and exchange session. It was corrected in `046682b...` so quote/session blockers are reported first; the ATR requirement remains mandatory.
- A genuine reporting-boundary defect was identified: `snapshot_status` treated missing diagnostic stage detail for a READY preparation row as a readiness failure, allowing another symbol's failure to downgrade the summary. It was corrected in `5742429...`; this summary remains explicitly non-authoritative (`global_gate=false`, `entry_authorized=false`).
- Rolling indicator readiness currently requires EMA20 and RVOL20 as readiness prerequisites. This is consistent with the user-approved scanner contract; the failing test expecting these to be optional is treated as a stale/contradictory test expectation and has not been used to weaken readiness.
- CI #4490 and #4492 were automatically triggered by prior commits. #4492 completed with **30 failed, 1008 passed**. Its failure list still included `test_final_paper_commit_rejects_stale_quote_and_closed_session` with `MANUAL_ENTRY_ROLLING_ATR_NOT_READY_FROM_CANDLE_STORE`; therefore the earlier statement that this test had disappeared was incorrect. Root cause: an early manual ATR check still preceded the final serialized quote/session rechecks. Commit `7e3627d...` removes that early check and moves the final exchange-session recheck ahead of manual candle/ATR validation inside the transaction. This latest fix is not yet CI-verified. The scanner-preparation summary failure remains absent in #4492. No manual tests were run.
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
- Syntax: CI #4500 Python and dashboard JavaScript syntax checks passed; whole-project readiness is not established.
- Focused paper MIS/execution regression suite: passed in CI #4500; its command includes `tests/test_paper_guardian_worker.py`.
- Full automated regression: CI #4500 failed (**29 failures, 1009 passes**).
- Scanner worker coverage: **93.29%**, below the configured 100% threshold.
- Test execution: authorized by the user; continue CI/regression verification.
- Full layer-by-layer audit: in progress; focused source review includes paper broker, guardian, risk, execution contract/policy, scanner preparation, rolling indicators, entry authority, history adapter, startup/shutdown, Candle Store and static dashboard/API contracts. The protected WebSocket implementation was not modified. Runtime behavior remains unverified.
- Source fixes are committed on `main`; paper preflight ordering fixes and Auto Target removal have CI evidence as described here. The full suite remains failing and release readiness is not established.
- Root-cause triage of CI failures: partial. Reviewed all 30 failures in #4492. The stale-quote/closed-session failure exposed a real ordering defect fixed in `7e3627d...`; #4494 then exposed a second masking order defect where an unavailable test security master hid the closed-session diagnostic, corrected in `275e193...` and awaiting #4495. Several other failures are stale or contradictory fixtures: the canonical-candle test supplies only 1m/5m rows and omits the required current-session 15m, feed-generation, rolling-indicator and signal-setup evidence; paper security-master tests use synthetic `ABC` keys not represented by the configured production watchlist; the rolling readiness test treats EMA20/RVOL20 as optional despite their agreed readiness-prerequisite role; and the two-position broker test does not provide fresh marks for existing positions. History tests mock the REST dispatch without invoking the required scheduler dispatch callback and expect direct REST/history fallback behavior that conflicts with the current preload/Candle Store boundary. Socket tests assert legacy helper/callback/fallback contracts; do not alter protected socket/candle code to satisfy them. A remaining paper readiness test expects an older rejection label (`SCAN_VALIDATION_NOT_PASSED`) instead of the current no-signal diagnostic (`NO_VALID_RESEARCH_SIGNALS`); investigate wording contract separately.
- Dashboard/API static contract review: inspected the Data Feed Quality API and its global-vs-per-symbol gating, plus `static/app.js` and `static/index.html` references. Missing legacy DOM IDs are guarded or are created dynamically; the current candle construction, Candle Store publication and per-symbol preparation tables have corresponding markup. Route registrations are distributed across the API, strategy, market and FYERS routers; no confirmed missing route was found. Dynamic browser/runtime behavior remains unverified.
- Protected pipeline static review: Candle Store exposes bounded non-blocking builder publication, a single writer, detached reads, generation-aware invalidation, and a latched queue-overflow failure state. Rolling indicators consume Candle Store revisions asynchronously and require EMA20/RVOL20/ATR14/VWAP/ADX14 readiness plus current-session 5m/15m freshness. No protected socket/candle/rolling-index code was changed.
- Paper execution/exit review: confirmed the active two-slot ceiling is enforced by the broker, candidate policy and config; 4× MIS is a simulation ceiling with a 25% reserve; final paper commit rechecks net RR after charges/spread/slippage, active stop risk, margin, participation and depth. Guardian L2 exits calculate depth-swept VWAP; insufficient verified L2 capacity blocks rather than falling back to an optimistic L1 fill. AUTO_STOP applies the configured additional adverse slippage model. The fixed AUTO_TARGET guardian close was removed: the stored target remains a reference/runway artifact, and execution-contract checks still require at least 2R available runway; the guardian no longer closes at target and broker automatic-exit exemptions no longer include AUTO_TARGET. Regression coverage sends price beyond the reference target and asserts the position remains open while trailing management continues. CI #4500 focused suite passed, including the guardian worker regression file; full-suite verification remains failed.
- Final release gates: pending.

## Next work sequence

1. Inspect and review the recent commits and their affected call sites (ongoing; cache-generation and Decimal normalization still need broader call-site review).
2. Read the architecture, candle aggregation, scanner policy, release gate, and existing layer-validation documents; reconcile them with source.
3. Audit non-protected layers and trace each stage end to end.
4. Triage the 31 CI failures against current source and intended contracts without changing protected areas.
5. Review paper broker, risk, security controls, guardian, reconciliation, and accounting; preserve max 2 positions and paper-only mode.
6. Review dashboard/API synchronization and diagnostic truthfulness.
7. Fix only verified defects within authorized boundaries; commit each completed unit to `main` and update this checkpoint.
8. Test execution is authorized by the user; use subsequent CI/regression runs to verify fixes, resolve failures, and repeat until release gates pass.
10. Report any externally untestable conditions (for example live FYERS connectivity, exchange/broker margin, live market behavior) as limitations, not as verified.

## Change log

- 2026-12-25: Created initial durable checkpoint from the inspected `main` HEAD and latest available CI evidence.
- 2026-12-25: Triaged CI #4485/#4492 failure logs; corrected scanner-preparation summary semantics; corrected manual paper-entry validation order again after #4492 proved the earlier change incomplete. Reconciled stale v22 documentation with the active paper MIS configuration. No tests were run manually. Current main HEAD before checkpoint refresh: `275e19308b60c73865b6368384db66af5088ec41`.

- 2026-12-25: User explicitly authorized fixing defects and running tests. CI #4494 confirmed 30 failed / 1008 passed; inspected full failure summary and found paper-entry diagnostic masking. Committed `275e193...` to reorder master load after session diagnostics without weakening final security controls. CI #4495 queued. Protected socket/candle implementation remains untouched; 2-slot limit and paper-only/live-disabled boundaries unchanged.


- 2026-12-25: Corrected the exit-policy conflict. Removed target-price-triggered closure from `services/paper_guardian.py`; retained target construction and minimum 2R runway validation in `services/execution_contract.py`. Removed `AUTO_TARGET` from broker's automatic-exit clock/L1-fallback exemptions. Expanded the uncapped-trailing regression to move the mark beyond the stored target and assert the position remains OPEN and the trailing stop advances. Commits: `abe3b78...` (guardian), `8cec400...` (regression), followed by broker exemption cleanup. Tests/CI pending.


## Latest Auto Target verification — 2026-12-25

Verified directly against GitHub `main` at HEAD `cb201c2a5bda0fea109558d363ce5ca9a1c03cf6`:

- `services/paper_guardian.py` (blob `3225c3c0f97eec54d1df824f75e9678b852ac20b`): the guardian has no `target_hit` branch and no `AUTO_TARGET` close reason. Its close decisions are based on protective stop conditions, prior-session recovery, and end-of-day square-off.
- `services/paper_broker.py` (blob `e9579b2ba8f18d120f6c50ec6bd25bbf88f96137`): no `AUTO_TARGET` automatic-exit exemption remains.
- `services/execution_contract.py` (blob `3c437d9b7566ef65837047c3b24998df8a1511d5`): the 2R requirement remains an entry/runway eligibility check. It validates at least 2R available runway and checks the reference target against the obstacle/ADR boundary; this is not a post-entry automatic take-profit instruction.
- `tests/test_paper_guardian_worker.py` (blob `368151acd8cc86ff1dadeb2379b15b531b994034`): `test_guardian_trails_past_ten_r_and_does_not_exit_at_reference_target` sends a mark of 160.00/160.05 against a stored target of 150.00, makes any close attempt fail the test, and asserts the persisted position remains OPEN, peak R exceeds 10, stop loss rises above 104, and a STOP_RAISED action is emitted.
- Workflow #4500's focused test command includes the entire guardian worker test file and passed. Therefore the targeted regression test passed in CI. This does not make the full CI run green.

### CI #4500 result

- Python syntax: passed.
- Dashboard JavaScript syntax: passed.
- Focused paper MIS/execution regression tests: passed.
- Full automated suite: **29 failed, 1009 passed**.
- Scanner worker coverage: **93.29%**, below the workflow's 100% threshold.
- Failures include the previously observed paper security-master fixture mismatch, canonical candle evidence fixture, protected socket contract tests, FYERS history dispatch/scheduling expectations, paper readiness diagnostic label, and rolling-indicator readiness expectation. Do not weaken protected socket/candle or fail-closed readiness behavior merely to satisfy stale tests; triage each failure against the current architecture.
- CI result: https://github.com/SadanandaRP/TradingPartner/actions/runs/51658976597

### Exit-policy interpretation confirmed

- No fixed 2R take-profit closure.
- 2R is a minimum entry runway/eligibility constraint only.
- The stored target price remains a reference for order terms and runway validation; it does not trigger a guardian exit.
- Trailing stop and protective-stop management govern profit protection; existing EOD and recovery controls remain.
- No change was made to the WebSocket/socket path, candle construction, rolling index, data-feed architecture, or the two-position limit.

This verifies the specific Auto Target removal and its focused regression test. It does **not** certify the whole application as defect-free or release-ready.
