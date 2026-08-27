# Data quality rule register

Twelve rules to begin with, and six added since. I capped the first set
deliberately: thirty rules nobody reads is worse than twelve that are each
justified, and every rule here has a reason in the last column rather than
existing because it was easy to write.

The six additions are listed separately rather than renumbered into the original
twelve, because *what I failed to think of first time* is the more useful part
of this document. Three of them exist because a real defect got past the
original set.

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
| DQ12 | source | `faers` | latest quarter within SLA | freshness | warn | 1 quarter | FAERS publishes quarterly with a lag. Warns if I am building on stale input. Implemented as dbt source freshness rather than in this runner. |

### Rules added after the twelve

Each of these exists because something went wrong that the original twelve did
not cover. They are listed separately rather than renumbered, so the register
shows what I did not think of first time.

| ID | Layer | Table | Rule | Type | Severity | Why it was added |
|---|---|---|---|---|---|---|
| DQ03b | silver | `faers_demo` | no surviving `caseid`/`caseversion` ties | uniqueness | fail | FDA republishes, so the same case at the same version can arrive in two quarters. DQ03 alone would not catch a non-deterministic tiebreak. |
| DQ09b | gold | `fact_adverse_event_drug` | every `date_key` resolves | referential integrity | fail | **dbt found this, not me.** DQ09 checked `drug_key` and I never wrote the equivalent for `date_key`, so a `dim_date` starting at 2010 against data reaching back to 1968 passed every Spark check I had. 52,463 orphans. |
| DQ10b | gold | `agg_adverse_event_month` | per-year rollup equals direct fact count | reconciliation | fail | DQ10 compares grand totals, and totals can match while individual years are wrong in offsetting directions. |
| DQ13 | silver | `faers_demo` | no withdrawn cases survive | consistency | fail | **This one caught a real idempotency bug.** Replaying an old quarter in an Airflow backfill resurrected 3,560 cases that later quarters had withdrawn, because deletions were applied per-quarter rather than globally. |
| DQ14 | gold | `dim_drug` | unknown member present | consistency | fail | Without the -1 row, DQ09 cannot be a hard rule - unmatched facts would have nowhere valid to point. |
| DQ15 | gold | `fact_*` | declared grain holds | uniqueness | fail | **This one caught a wrong grain declaration.** 216,810 violations: FAERS DRUG carries one row per dose regimen, not one per drug. |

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

**Result: 21 of 21 fixtures behaved as expected, 10 of 10 planted defects
detected.**

Every rule gets a matched pair - a clean fixture that must pass and one with a
planted defect that must be caught. Testing only the defect would miss a rule
that fails everything indiscriminately, which is just as broken as one that
catches nothing.

Two fixtures are worth calling out because they test the reasoning rather than
the plumbing:

- `DQ06-exempt` asserts that a null in an *exempt* column does **not** fire.
  That is the CMS beneficiary suppression exemption, and a rule that fired on it
  every run would train me to ignore the whole register.
- `DQ08-clean` asserts that a version ending 2026-06-01 and its replacement
  starting 2026-06-01 do **not** count as overlapping. That is the half-open
  interval convention, and getting it wrong produces a one-day gap or overlap on
  every single SCD2 change.

The suite also earned its keep immediately: on its first run it failed, because
the engine's failing-row sampler broke on any query returning two columns with
the same name - which is exactly how a reconciliation check gets written. That
was a bug in the DQ engine itself, found before it reached a production rule.

## What the rules have actually caught

Not hypothetical. Each of these was a real defect in my own pipeline:

1. **DQ15** - wrong grain declaration on `fact_adverse_event_drug`, 216,810
   violations. FAERS DRUG is one row per dose regimen.
2. **DQ13** - 3,560 withdrawn cases resurrected by replaying an old quarter in
   an Airflow backfill. A genuine idempotency bug in the deletion step.
3. **dbt `relationships`** - 52,463 fact rows with an unresolvable `date_key`,
   in a check my own Spark suite did not have. DQ09b exists because of it.

The first was found by asserting a grain instead of documenting it. The second
was found by orchestrating a replay instead of running jobs in order by hand.
The third was found by building the same model twice in two engines. None of
them would have surfaced from reading the code.
