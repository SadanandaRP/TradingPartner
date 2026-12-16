# 22 release gates

All 22 gates remain `NOT_EVIDENCED` until their required real evidence and independent reviewers are recorded. The presence of a module, dashboard indicator, test or checklist does not pass a gate.

1. Licensed data rights
2. Broker and regulatory permissions
3. Technical architecture verification
4. Historical data integrity
5. Strategy statistical validation
6. Locked holdout validation
7. Paper trading acceptance
8. Order execution integrity
9. Durable event ledger
10. Transactional reservation safety
11. Guardian and gateway authority
12. Broker reconciliation
13. No blind duplicate dispatch
14. Database split-brain protection
15. Risk approval freshness
16. Non-atomic snapshot handling
17. Execution-quality validation
18. FHS calibration and stress validation
19. Portfolio liquidity stress
20. Strategy degradation detection
21. Disaster recovery and restore
22. Independent release approval

## Current implementation boundary

TradingPartner is a loopback-only local PAPER/RESEARCH prototype. FYERS is read-only and live broker order placement is hard-disabled. The local paper broker writes simulated positions to SQLite; it is not a production ExecutionGateway and does not reconcile with broker orders, trades or positions. The process lock protects one local runtime instance; it is not distributed fencing or cross-machine failover.

No environment variable, API call or UI action may mark a critical gate passed. Gate status requires independently reproducible evidence tied to the exact source/configuration identity.
