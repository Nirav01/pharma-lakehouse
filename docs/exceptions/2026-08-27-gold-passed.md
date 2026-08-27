# Data quality exception report

**Scope:** run `dq_20260827T165851Z_31a2e221`  
**Generated:** 2026-08-27 17:12:16 UTC  
**Outcome:** PASSED

12 passed, 0 warned, 0 failed across 4 tables.

No exceptions. Every rule passed.

## All checks

| Status | Rule | Type | Severity | Table | Scope | Failing |
|---|---|---|---|---|---|---|
| pass | DQ10 | reconciliation | fail | `agg_adverse_event_month` | all | 0 |
| pass | DQ10b | reconciliation | fail | `agg_adverse_event_month` | all | 0 |
| pass | DQ07 | uniqueness | fail | `dim_drug` | all | 0 |
| pass | DQ08 | consistency | fail | `dim_drug` | all | 0 |
| pass | DQ14 | consistency | fail | `dim_drug` | all | 0 |
| pass | DQ06 | completeness | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ09 | referential integrity | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ09b | referential integrity | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ11 | validity | warn | `fact_adverse_event_drug` | all | 1,066,140 |
| pass | DQ15 | uniqueness | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ09 | referential integrity | fail | `fact_prescriber_drug_year` | all | 0 |
| pass | DQ15 | uniqueness | fail | `fact_prescriber_drug_year` | all | 0 |

---

Generated from `meta.dq_results`, which is append-only. If this report and that table disagree, the table is right.
