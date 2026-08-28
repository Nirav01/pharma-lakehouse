# Data dictionary

Grain is stated first for every table, before any column list. It is the thing
that gets asked about most and the thing that is expensive to get wrong, and a
table whose grain is not written down is a table nobody can safely join to.

Row counts are filled in from `meta.pipeline_metrics` rather than typed by hand.

---

## Grain summary

| Table | Grain | Source |
|---|---|---|
| `fact_adverse_event_drug` | one row per case (latest surviving version) per reported drug | FAERS DEMO + DRUG |
| `fact_prescriber_drug_year` | one row per prescriber NPI per drug per data year | Part D Prescribers by Provider and Drug |
| `fact_drug_spend_year` | one row per drug per manufacturer per year | Part D Spending by Drug |
| `agg_adverse_event_month` | one row per event month per drug per seriousness flag per reporter country | derived from `fact_adverse_event_drug` |
| `agg_drug_year` | one row per data year per drug | derived from `fact_prescriber_drug_year` |
| `dim_drug` | one row per `product_ndc` per validity period (SCD type 2) | openFDA NDC Directory snapshots |
| `dim_manufacturer` | one row per normalised manufacturer name (SCD type 1) | NDC labeler + Part D `Mftr_Name` |
| `dim_prescriber` | one row per NPI (SCD type 1) | Part D Prescribers |
| `dim_geography` | one row per geography level and code | Part D Prescribers by Geography |
| `dim_date` | one row per calendar day | generated, 2010-01-01 to 2027-12-31 |

### On the naming of `fact_prescriber_drug_year`

CMS aggregates Part D before publishing it. There is one row per prescriber per
drug per year, and claim-level Part D data is not public anywhere. A table named
`fact_prescription_claim` would read better on a diagram and would be a false
statement about its grain, so it is named for what it actually is.

---

## fact_adverse_event_drug

**Grain:** one row per case (latest surviving version) per **reported drug**. A
case reporting three drugs produces three rows.

Superseded case versions do not appear: the join to `silver.faers_demo` is on
`primaryid`, and only the winning version of a case survives there, so a
superseded version's drug rows simply do not join. Cases FDA has withdrawn are
removed in silver and so cannot appear here either.

### The grain I got wrong first

I originally declared this as one row per case per `drug_seq` and it was wrong.
DQ15 failed with 216,810 violations, which is the single most useful thing the
data quality layer has done.

FAERS `DRUG` carries **one row per dose regimen**, not one per drug. The same
drug on the same case appears once for each route or dosing variant reported:

```
251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Oral$1 dosage form, bid
251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Topical$1 dosage form, bid
```

Same case, same `drug_seq`, same drug, different route. `(primaryid, drug_seq)`
is therefore not unique in the source: 15,331,396 DRUG rows carry 14,756,819
distinct pairs.

Keeping both rows would count one reported drug twice in exactly the question
this fact exists to answer. So the regimens are collapsed to one row per
reported drug, the variants are kept rather than discarded, and
`source_regimen_rows` records how many collapsed. The fact went from 11,786,267
rows to 11,337,833.

I only found this because the grain was asserted as a rule rather than written
in a document. A grain statement nobody tests is a comment.

| Column | Type | Description | Source | Transformation | Null? |
|---|---|---|---|---|---|
| `adverse_event_key` | bigint | Surrogate for the grain | derived | `xxhash64(caseid, drug_seq)` | no |
| `caseid` | bigint | FAERS case identifier, stable across versions | `DEMO.caseid` | cast | no |
| `primaryid` | bigint | Identifies a specific case *version* | `DEMO.primaryid` | cast | no |
| `caseversion` | int | Version number of this case | `DEMO.caseversion` | cast | no |
| `drug_seq` | int | Sequence of this drug within the case | `DRUG.drug_seq` | cast | no |
| `drug_key` | bigint | FK to `dim_drug`, version current at event date | derived | SCD2 as-of join, `-1` if unresolved | no |
| `date_key` | int | FK to `dim_date` | derived | `yyyyMMdd` of `event_date`, `-1` if none | no |
| `drug_key_resolution` | string | How `drug_key` was chosen | derived | `as_of_event_date` / `current_version_fallback` / `unmatched` | no |
| `match_method` | string | Which rung of the matching ladder resolved the name | `drug_name_map` | see below | no |
| `product_ndc` | string | Resolved NDC product code | `drug_name_map` | - | yes |
| `drugname` | string | Raw reporter free text, preserved verbatim | `DRUG.drugname` | none | yes |
| `prod_ai` | string | Active ingredient as reported | `DRUG.prod_ai` | none | yes |
| `role_cod` | string | PS / SS / C / I - suspect, concomitant, interacting | `DRUG.role_cod` | none | yes |
| `event_date` | date | Event date, only where precision allows | `DEMO.event_dt` | see date handling | **yes** |
| `event_date_precision` | string | `day` / `month` / `year` / `unknown` | `DEMO.event_dt` | inferred from string length | no |
| `event_month` | string | `yyyy-MM`, or `unknown` | derived | partition key | no |
| `reporter_country` | string | Country of the reporter | `DEMO.reporter_country` | trim, upper | yes |
| `sex`, `age`, `age_cod` | string, double, string | Patient demographics as reported | `DEMO` | trim, upper, cast | yes |
| `is_serious` | boolean | Any outcome in DE, LT, HO, DS, CA, RI | `OUTC.outc_cod` | see below | no |
| `is_death` | boolean | Outcome includes DE | `OUTC.outc_cod` | - | no |
| `outcome_codes` | array<string\> | All outcome codes on the case version | `OUTC` | collect_set, sorted | yes |
| `reaction_count` | bigint | Number of reactions on the case version | `REAC` | count | yes |
| `routes` | array<string\> | Every route reported for this drug | `DRUG.route` | collect_set over collapsed regimens | yes |
| `dose_forms` | array<string\> | Every dose form reported | `DRUG.dose_form` | collect_set | yes |
| `dose_variants` | array<string\> | Every dose amount and unit reported | `DRUG.dose_amt`, `dose_unit` | collect_set | yes |
| `source_regimen_rows` | bigint | How many source DRUG rows collapsed into this one | derived | count | no |

**`is_serious` excludes `OT`.** OT is FAERS's catch-all "other serious"
category. Including it would inflate the serious share substantially, and the
codes that carry clinical meaning are the six named above.

**`drug_key_resolution` exists so the SCD2 join is auditable.** An event with no
resolvable date cannot be matched to a validity window, so it falls back to the
current version. That fallback is recorded per row rather than hidden - silently
using the current version for everything would defeat the point of building a
type 2 dimension at all.

### Known limitations

- FAERS is a spontaneous reporting system. There is no denominator, reporting is
  voluntary and biased, and a report is not evidence of causation. This table
  supports counting what was reported and nothing stronger.
- `drug_key = -1` rows are real events whose drug name could not be matched.
  They are kept deliberately (see `questions.md`); excluding them from an
  analysis is a choice the analyst has to make explicitly.
- One case can report the same drug more than once at different sequences. That
  is the source's behaviour, not a duplicate.

---

## dim_drug (SCD type 2)

**Grain:** one row per `product_ndc` per validity period.

Validity is **half-open**: `[valid_from, valid_to)`. A version superseded on
date D has `valid_to = D`, and its replacement has `valid_from = D`. The
containment test is therefore uniformly `valid_from <= d AND d < valid_to`, with
no off-by-one and no ambiguity about whether the end is inclusive. The open end
is `9999-12-31`.

| Column | Type | Description | Tracked? |
|---|---|---|---|
| `drug_key` | bigint | Surrogate, unique per *version* | - |
| `product_ndc` | string | Durable natural key, stable across versions | - |
| `brand_name` | string | Brand name | **yes** |
| `generic_name` | string | Generic name | **yes** |
| `labeler_name` | string | Labeler, usually the manufacturer | **yes** |
| `dosage_form` | string | Tablet, capsule, solution | **yes** |
| `route` | string | First route of administration | **yes** |
| `marketing_category` | string | NDA, ANDA, OTC monograph | **yes** |
| `marketing_end_date` | string | Present only once marketing has stopped | **yes** |
| `product_type`, `application_number`, `marketing_start_date`, `rxcui` | string | Carried, not tracked | no |
| `attr_hash` | string | SHA-256 over the tracked attributes | - |
| `valid_from`, `valid_to` | date | Half-open validity interval | - |
| `is_current` | boolean | True for the live version | - |

`product_ndc` is **not** unique in the source - 137,468 NDC rows carry 135,042
distinct NDCs, because a product can have several SPL labelling versions. One is
chosen per NDC, ordered by `spl_id` descending, so the choice is deterministic
and the dimension is reproducible.

### Known limitations

- **The observed history is short.** Type 2 only means something with snapshots
  separated by real elapsed time. The count of genuinely observed changes is
  whatever the snapshot dates in `_snapshot_date` support, and any run using
  `--derive-second` is labelled as derived in `meta.pipeline_metrics`.
- The labeler is not always the manufacturer. NDC records the labeler; for
  repackagers those differ.

---

## Drug name matching (`silver.drug_name_map`)

`match_method` records which rung of the ladder resolved a name:

| Value | Meaning |
|---|---|
| `exact_brand` | Cleaned name matched an NDC `brand_name` exactly |
| `exact_generic` | Cleaned name matched an NDC `generic_name` exactly |
| `fallback_brand` / `fallback_generic` | Matched after collapsing salt forms |
| `rxnav_approximate` | Matched by RxNav fuzzy lookup above the score floor |
| `unmatched` | Nothing matched; the row keeps its raw text and gets `drug_key = -1` |

Salt collapsing is deliberately a *fallback*, never the primary key. Removing
salts merges "metoprolol tartrate" and "metoprolol succinate", which are
genuinely different products, so it must never pre-empt an exact match.

`candidate_count` records how many NDC products shared the matched name. A
single brand maps to many NDC products - pack sizes, strengths, repackagers -
and free text cannot identify which, so one representative is chosen by earliest
marketing start date. The ambiguity is recorded rather than discarded.

---

## Suppression in Part D

`tot_benes` is blank wherever the beneficiary count is between 1 and 10. That is
CMS disclosure control protecting patient privacy - the data working correctly,
not missing data.

`benes_suppressed` makes this explicit as a boolean rather than leaving a null
for a downstream rule to trip over. DQ06 exempts the column by name, in the rule
definition rather than in a comment. `agg_drug_year` sums only unsuppressed rows
and carries `rows_with_suppressed_benes` alongside, so the gap is visible rather
than looking like a genuine zero.

---

## Metadata columns

Every bronze row, and everything derived from one, carries:

| Column | Purpose |
|---|---|
| `_source_system` | Which source produced it |
| `_source_file` | The exact file on disk |
| `_file_hash` | SHA-256 of that file at download time, from `data/_manifest.csv` |
| `_batch_id` | The pipeline invocation |
| `_load_ts` | When it landed |
| `_row_hash` | SHA-256 over the business columns, for exact-duplicate detection |
| `_corrupt_record` | The raw line, where the parser could not handle it |

`_file_hash` is the link that makes lineage real rather than decorative: any
gold row can be traced back to the exact bytes it came from, and those bytes can
be verified unchanged. See `lineage_audit_note.md`.
