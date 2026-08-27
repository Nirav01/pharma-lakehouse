# Data quality rule register

Twelve rules. I capped it deliberately: thirty rules nobody reads is worse than
twelve that are each justified, and every rule here has a reason in the last
column rather than existing because it was easy to write.

Two conventions:

- **fail** raises, so the Airflow task fails and downstream tasks do not run.
  Bad data does not reach gold.
- **warn** records to `dq_results` and lets the DAG continue. I use warn where a
  breach means "look at this", not "stop".

Results land in `meta.dq_results`, append-only and partitioned by
`logical_date`, so the rule set produces a history rather than a snapshot. The
exception report for a run is a query over that table.

---

## The rules

| ID | Layer | Table | Rule | Type | Severity | Threshold | Rationale |
|---|---|---|---|---|---|---|---|
| DQ01 | bronze | `faers_*` | corrupt record share | conformance | warn | < 0.1% of rows | Format drift across quarters is expected; silent loss is not. A jump here is my early warning that FDA changed the file. |
| DQ02 | bronze | all | row count vs source file line count | completeness | fail | exact | Detects truncated downloads. Neither fda.gov nor data.cms.gov sends `Content-Length`, so this is the real check, backed by zip validation at download time. |
| DQ03 | silver | `faers_demo` | `caseid` unique | uniqueness | fail | 0 duplicates | The deduplication contract. If this fires, my latest-version logic is wrong and every event count downstream is inflated. |
| DQ04 | silver | `faers_drug` | drug name match rate | conformance | warn | >= floor set from first clean run | Detects reference data drift. A sudden drop means the NDC snapshot moved under me, not that the world changed. |
| DQ05 | silver | `partd_prescriber` | row count variance vs prior year | volume | warn | within 20% | Detects partial loads. Needs two data years, which is why I pulled DY2023 as well as DY2024. |
| DQ06 | silver | all | null rate on required columns | completeness | fail | 0 on keys | **Exemption:** `Tot_Benes` and other beneficiary counts are suppressed by CMS where the count is 1-10. Those nulls are deliberate disclosure control, not missing data, and the rule excludes them by name rather than by comment. |
| DQ07 | gold | `dim_drug` | exactly one current row per `product_ndc` | uniqueness | fail | 0 violations | SCD2 contract. An SCD2 implementation without this assertion is not finished. |
| DQ08 | gold | `dim_drug` | no overlapping validity periods | consistency | fail | 0 violations | SCD2 contract, the half that catches a bad merge rather than a bad flag. |
| DQ09 | gold | `fact_*` | every FK resolves to a dimension row | referential integrity | fail | 0 orphans | Only enforceable as a hard rule because unmatched values resolve to the -1 unknown member instead of being dropped. |
| DQ10 | gold | `agg_adverse_event_month` | reconciles to fact totals | reconciliation | fail | exact | The additivity contract. If the aggregate and the fact disagree, the aggregate is a lie and nobody would notice from the numbers alone. |
| DQ11 | gold | `fact_adverse_event_drug` | NDC code validity vs reference | validity | warn | >= floor | Free-text sourced codes will never be 100%. I want the number tracked, not enforced. |
| DQ12 | source | `faers` | latest quarter within SLA | freshness | warn | 1 quarter | FAERS publishes quarterly with a lag. Warns if I am building on stale input. |

---

## Notes on rules I nearly got wrong

**DQ06 and the suppressed beneficiary counts.** My first instinct was a blanket
null-rate rule across all columns. That would have fired on every single Part D
run forever, and the natural response to a rule that always fires is to stop
reading it — which would have made the whole register worthless. CMS suppresses
`Tot_Benes` wherever the count is between 1 and 10, for patient privacy. The
nulls are the data working correctly. The exemption is written into the rule
definition, not left as a comment for future me to misread.

**DQ01 as warn, not fail.** Corrupt records in bronze are a signal, not a
failure. Bronze's contract is that nothing is dropped, so a corrupt row is
already captured in `_corrupt_record` and counted. Failing the load would throw
away the evidence.

**DQ02 as fail.** The opposite call, because a truncated download is
indistinguishable from a genuinely smaller quarter unless I check. This is the
rule that catches the thing I would otherwise never notice.

**DQ10 as exact.** No tolerance. The aggregate is built from counts and sums
only, so it is either exactly right or it is broken; a percentage tolerance here
would just be a way of not finding out.

---

## Proving the rules actually catch things

A rule set nobody has tested is a hope. `tests/inject_defects.py` takes a clean
partition and plants one known defect per rule — a duplicated case, an orphaned
FK, a truncated file, an out-of-range date, an overlapping SCD2 period — then
runs the suite and asserts every planted defect is caught.

"Twelve rules over N million rows, all M planted defects detected" is a claim I
can defend. "Implemented data quality checks" is not.

**open** — populated once the suite runs.
