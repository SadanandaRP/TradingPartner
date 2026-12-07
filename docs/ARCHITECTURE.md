# Architecture
Modular monolith: browser UI -> FastAPI router -> domain services -> SQLite WAL event journal. The UI cannot submit broker orders. Only a paper simulator exists in this build.

Fail-closed statuses: demo data DEGRADED; FHS INSUFFICIENT_DATA; strategy WATCH; release NOT_APPROVED; live entries unauthorized.

A local SQLite journal does not provide distributed fencing, independent approval, broker reconciliation or disaster recovery. See README for remaining production gaps.
