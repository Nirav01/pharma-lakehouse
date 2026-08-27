# Data quality exception report

**Scope:** run `dq_20260827T152145Z_ea1d6ba9`  
**Generated:** 2026-08-27 17:11:57 UTC  
**Outcome:** FAILED

10 passed, 0 warned, 1 failed across 4 tables.

## Exceptions

| Status | Rule | Layer | Table | Scope | Failing | Scanned | Threshold |
|---|---|---|---|---|---|---|---|
| **FAIL** | DQ15 fact grain is one row per case per drug sequence | gold | `fact_adverse_event_drug` | all | 216,810 | 11,786,267 | 0 |

### Detail

**DQ15 - fact grain is one row per case per drug sequence** (`fact_adverse_event_drug`, fail)

- 1.8395% of rows scanned
- sample failing keys: `26467540|3`, `26478150|2`, `26494311|4`, `17175343|1`, `26527233|1`

## All checks

| Status | Rule | Type | Severity | Table | Scope | Failing |
|---|---|---|---|---|---|---|
| fail | DQ15 | uniqueness | fail | `fact_adverse_event_drug` | all | 216,810 |
| pass | DQ10 | reconciliation | fail | `agg_adverse_event_month` | all | 0 |
| pass | DQ10b | reconciliation | fail | `agg_adverse_event_month` | all | 0 |
| pass | DQ07 | uniqueness | fail | `dim_drug` | all | 0 |
| pass | DQ08 | consistency | fail | `dim_drug` | all | 0 |
| pass | DQ14 | consistency | fail | `dim_drug` | all | 0 |
| pass | DQ06 | completeness | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ09 | referential integrity | fail | `fact_adverse_event_drug` | all | 0 |
| pass | DQ11 | validity | warn | `fact_adverse_event_drug` | all | 1,098,924 |
| pass | DQ09 | referential integrity | fail | `fact_prescriber_drug_year` | all | 0 |
| pass | DQ15 | uniqueness | fail | `fact_prescriber_drug_year` | all | 0 |

---

Generated from `meta.dq_results`, which is append-only. If this report and that table disagree, the table is right.
