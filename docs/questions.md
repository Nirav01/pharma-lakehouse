# Questions I want to be able to answer

I am writing these as I build rather than afterwards. The point of this project
is to understand the patterns, not to have a repo, and the test of whether I
understand something is whether I can explain the trade-off I made without
looking it up.

Answers marked **open** are ones I have not earned yet. I would rather leave
them open than write something plausible.

---

## Why bronze / silver / gold rather than staging / enterprise / presentation?

Mostly the same idea wearing different clothes, and I have run the second
version for real, so this is the comparison I find genuinely interesting.

The shared instinct is: land it raw, conform it, then shape it for consumption.
Where they differ:

- **Staging in a classic warehouse is usually transient.** You truncate and
  reload it. Bronze is meant to be permanent and immutable, so you can replay
  everything downstream without going back to the source. That changes the
  storage cost calculation, and it changes what you do when you find a bug in
  silver six months later: with a real bronze you re-derive, without one you
  re-ingest and hope the source has not moved on.
- **The enterprise layer is modelled** (3NF, conformed dimensions, an integrated
  view of the business). Silver is conformed but not necessarily modelled: it is
  still one row per source grain. The modelling happens in gold here, whereas in
  the classic stack much of it happens in the middle tier.
- **Medallion assumes schema-on-read is available to you.** Bronze can accept a
  file whose columns changed this quarter and sort it out later. A staging table
  with fixed DDL cannot; the load just fails.

The honest summary is that medallion is the same instinct adapted to cheap
object storage and engines that read semi-structured files, and the biggest
practical difference is that bronze is kept rather than thrown away.

---

## What is the grain of each fact, and how did I decide?

Written up properly in `data_dictionary.md`; the reasoning lives here.

The one I want to be asked about is `fact_prescriber_drug_year`. It is one row
per prescriber NPI per drug per year, and it is *not* claim level. CMS
aggregates before publishing, and claim-level Part D data is not public at all.

So I did not name it `fact_prescription_claim`, even though that would read
better on a diagram, because the name of a fact table is a claim about its grain
and that one would be false. If someone asks why there is no claim-level fact,
the answer is that the data does not exist publicly — and knowing that is worth
more than the prettier table name.

The final grain statements, all asserted as rules rather than left in a document:

| Fact | Grain | Rows | Asserted by |
|---|---|---|---|
| `fact_adverse_event_drug` | one case (latest surviving version) per reported drug | 11,337,833 | DQ15 + dbt `unique_combination_of_columns` |
| `fact_prescriber_drug_year` | one prescriber NPI per drug per data year | 54,818,770 | DQ15 |
| `fact_drug_spend_year` | one drug per manufacturer per year | 61,405 | grain of the unpivot |

**I got the first one wrong and the rule caught it.** I declared it as one row
per case per `drug_seq`; DQ15 failed with 216,810 violations. FAERS `DRUG`
carries one row per *dose regimen*, so a drug reported with two routes occupies
two source rows:

```
251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Oral$1 dosage form, bid
251250988$25125098$1$PS$LYRICA$PREGABALIN$1$Topical$1 dosage form, bid
```

Collapsing those took the fact from 11,786,267 rows to 11,337,833.

That is the answer I would actually give to this question now: the grain is what
the assertion says it is, and I know because it failed once. A grain statement
nobody tests is a comment.

---

## My pipeline reruns for a partition that is already loaded. What happens?

Nothing bad, and specifically: that partition is rewritten and every other
partition is untouched.

The mechanism is `mode("overwrite")` plus `option("replaceWhere", "<key> =
'<value>'")`, where the partition value comes from Airflow's `logical_date`
rather than from `now()`. Delta rewrites only the files matching the predicate
and records a new version in the transaction log.

I proved this rather than assuming it — `tests/smoke_spark_delta.py` writes two
quarters, re-runs one, and asserts the other still has exactly its original row
count. That test exists because "idempotent" is a word anyone can type.

The `logical_date` half matters as much as the `replaceWhere` half. A job that
derives its partition from the wall clock is not backfillable, and a backfill is
just a rerun with an old date. Verified rather than assumed: the XCom from the
backfill shows `logical_date 2024-04-01` producing partition `2024Q2`.

### Where this answer was wrong, and what the rerun actually found

I wrote the paragraphs above before running a real backfill, and they were
overconfident. The first Airflow backfill of 2024Q2 **failed** - DQ13, 3,560
surviving deleted cases.

The version MERGE was fine. Replaying a quarter cannot change it, because no
incoming `caseversion` is ever strictly greater than itself. That half of the
claim held.

Deletion did not, because it is not symmetric in the same way. Each FAERS
quarter ships a list of case ids FDA has withdrawn, and I applied only the list
belonging to the quarter being processed. Replaying 2024Q2 re-inserted its DEMO
rows - including cases that quarters *after* it had since withdrawn - and a
quarter-scoped delete list has no idea those later withdrawals exist. So the
replay silently resurrected 3,560 retracted safety cases.

The fix is to recognise that withdrawal is monotonic: once FDA retracts a case
it stays retracted, so the correct scope is every delete list ever landed, not
the current quarter's. After that change, re-running 2024Q2 removed the 3,560
and `silver.faers_demo` converged back to exactly 2,819,268 - the same count as
the original clean load.

**The lesson I actually want to carry from this** is that "idempotent" is a
property of each individual operation, not of a job, and I had checked the
mechanism I was proud of while not checking the one sitting next to it.
`replaceWhere` and the MERGE were genuinely replay-safe. The delete step was
not, and it was in the same function.

It is also the strongest argument in this repo for the orchestration layer
existing at all. I had run every one of these jobs by hand, in order, many
times, and never hit it - because running them in order is exactly the case that
works. It took a backfill, which replays an old partition after newer ones, to
expose it, and a DQ rule to make the failure visible rather than silent.

---

## Where does Z-ordering help, and where does it do nothing?

**Short answer: it helped nowhere, and I can now say exactly why.**

What I predicted before running it:

- Q1 (one month, one drug): partition pruning does most of the work, Z-order
  adds a little on top.
- Q2 (full history, one drug): partitioning cannot help because the predicate
  never touches the partition column, so **this is where Z-order earns its
  keep**.
- Q3 (full scan): Z-order does nothing, compaction is what matters.

Q1 and Q3 were right. **Q2 was wrong, and the reason is my own design
decision.**

Z-order skips files using per-file min/max statistics, which only works if
similar values sit near each other. `drug_key` is `xxhash64` of the natural key,
chosen deliberately so a rebuilt dimension does not renumber every key. A hash
is uniformly distributed by construction, so every file's `[min, max]` spans
nearly the whole key space and **nothing can ever be skipped**. Config D scanned
393 files out of 393 - identical to plain compaction.

I added a fifth configuration to test that rather than just assert it.
Z-ordering on `product_ndc`, the natural key, skipped **58 of 393 files**. So
the mechanism works fine; the hash was defeating it.

Even so it was not worth it: those 58 files were the small ones, so bytes barely
moved (301.2 vs 301.8 MiB) and E was *slower* in wall clock than D.

**The result I did not predict at all is more useful.** Partitioning by
`event_month` on its own made Q2 and Q3 *slower than doing nothing* - 1.8 s vs
0.7 s on Q3 - and read more bytes than the unpartitioned table. ~790 monthly
partitions produced 4,649 files averaging 0.08 MB, and per-file overhead swamped
everything. Partitioning helped the one query that filtered on the partition
column and hurt the other two.

So the honest ranking, on this data at this size:

1. **Compaction** - largest and most reliable effect, on every query shape
   (4,649 files to 485; Q3 1.833 s to 0.495 s)
2. **Partitioning** - 16x fewer bytes on Q1, a net negative elsewhere
3. **Z-ordering** - negligible, and structurally incapable of helping on a
   hashed surrogate key

The thing I would take to another project: **the value of a layout decision
depends on the query shape, and "partition it" is not free.** I would now expect
to be asked which queries a partitioning scheme is meant to serve, and to have
an answer.

Full numbers and the measurement protocol are in `benchmark.md`.

---

## Drug names that never matched: what did I do with them?

They get `drug_key = -1`, the unknown member, and they stay in the fact table.

Dropping them would be the worst available option, because unmatched names are
not randomly distributed. Free-text drug names fail to match when they are
misspelled, when they are combination products, or when they are foreign trade
names — and those correlate with exactly the kind of report I would least want
to silently delete from a safety dataset. Dropping them would bias every count
downstream and nothing would ever tell me.

Keeping them as -1 buys two other things: referential integrity stays a hard
rule rather than a soft one (every FK resolves, so DQ09 can demand zero
orphans), and the unmatched rate becomes a measurable quantity I can track over
time instead of an invisible loss.

**The measured number is 9.40%**, not 12: 1,066,140 of 11,337,833 fact rows carry
`drug_key = -1`. Every one of them is still in the table.

Measured by *distinct name* the unmatched share is far larger - 80.9% of the
115,439 distinct names never matched - and that gap is the point. A small number
of very common drugs cover most rows, so the same matching run is 19.09%
successful by name and 90.44% by volume. Quoting only the second would be
flattering; quoting only the first would suggest the matching barely works.

---

## A DQ rule fails at two in the morning. Walk me through what happens.

Severity decides, and the mechanism is worth being concrete about because it is
what separates a rule set from a dashboard nobody reads.

A **warn** writes a row to `meta.dq_results` and the DAG continues. A **fail**
makes `dq/run_checks.py` exit non-zero, which fails the Airflow task, which means
every downstream task is not scheduled. Bad data does not reach gold — not
because someone notices, but because the graph will not run.

The gates sit after each layer: `dq_bronze` between landing and silver,
`dq_silver` between silver and the gold trigger, `dq_gold` before dbt tests.

The final task in every DAG carries `trigger_rule="all_done"`, so
`dq/exception_report.py` runs whatever happened upstream. That matters more than
it sounds: a run that failed is precisely the run whose evidence I want written
down, and a report that only exists for successful runs documents nothing worth
documenting. It lands in `docs/exceptions/<logical_date>.md`, generated from the
results table rather than from the checks as they ran, so it is a query over the
audit trail rather than a second account of it.

At 2am, then: nothing pages me, the DAG stops, gold keeps yesterday's data
rather than accepting today's bad data, and there is a written report naming the
rule, the table, the partition, the failing row count and up to five example
keys. In the morning I read the report, not the logs.

**What I would want and do not have:** alerting. There is no notification
channel wired up, so "at 2am" really means "when I next look". In a real
deployment that is the gap I would close first — and a rule that fails silently
until someone checks is much closer to no rule at all than the rest of this
machinery makes it look.

I know the mechanism works because it has already fired for real. DQ15 caught a
wrong grain declaration in `fact_adverse_event_drug` — 216,810 violations — and
that failure is what led to finding that FAERS DRUG carries one row per dose
regimen rather than one per drug. See `data_dictionary.md`.

---

## Why SCD2 on drug and SCD1 on prescriber?

Because I care about history for one and not the other, and that is a modelling
decision rather than a technical one.

For drug: if a product's marketing category or labeler changes, adverse events
reported in 2024 still need to join to what that product *was* in 2024. Losing
that would misattribute events to the wrong manufacturer. So the change has to
be tracked, with validity periods.

For prescriber: I hold annual snapshots, the attributes are descriptive (name,
city, specialty), and nothing downstream asks what a prescriber's city was at
the time of the claim. Type 2 there would be cost with no consumer.

The general rule I am taking from this: use type 2 when a fact needs to join to
the version of an attribute that was current when the fact happened. Otherwise
type 1.

### The mistake I made building it

My first version set `valid_from` on the initial load to the snapshot date. That
is what every SCD2 example shows, and here it was wrong in a way that produced
no error at all.

My only NDC snapshot is dated 2026-08-27. The FAERS events run 2024 to 2026, so
every single one of them fell *before* the earliest validity window, the as-of
join matched nothing, and the fallback to the current version silently caught
everything. **19 rows out of 11,786,267 resolved through the SCD2 join.** The
dimension was structurally correct, passed DQ07 and DQ08, and was completely
inert.

The fix was to recognise what the initial load actually knows. Setting
`valid_from` to the snapshot date asserts the product did not exist before I
first looked at it, which is false. The honest opening bound is the product's
own `marketing_start_date` - the earliest date the source says it existed - with
1900-01-01 as a sentinel where that is missing (it was missing for exactly one
product out of 135,042). Later snapshots still open at their snapshot date,
because there the change genuinely was observed between two known points.

After that change, **4,579,693 rows resolve through the validity window**
instead of 19.

What I take from this: the tests I had written could not have caught it. DQ07
and DQ08 assert the dimension is internally consistent, and it was. What was
wrong was the relationship between the dimension and the facts joining to it,
and the only reason I noticed is that I recorded `drug_key_resolution` per row
rather than just resolving the key. Instrumenting *how* a join resolved, not
just whether it did, is the thing that made a silent modelling error visible.

---

## How do I know the monthly aggregate agrees with the fact?

Because a test fails if it does not.

The aggregate is built from counts and sums only, so it is fully additive:
rolling months up to a quarter is `SUM()`, never a re-aggregation from the fact
table. That property is the entire reason to have the aggregate.

DQ10 compares `SUM(event_count)` from `agg_adverse_event_month` against
`COUNT(*)` from `fact_adverse_event_drug` over the same filter set, and fails on
any difference. It is a hard rule in the DAG, not a query I ran once in a
notebook and felt good about.

The dbt singular test `assert_aggregate_reconciles_to_fact` asserts the same
thing independently in SQL, and `assert_dbt_gold_matches_spark_gold` goes
further: it checks that the aggregate dbt built from its own fact agrees with
the one PySpark built from its own. Both pass.

There is also a second reconciliation, DQ10b, which I added because DQ10 is not
sufficient on its own. DQ10 compares grand totals, and grand totals can match
while individual years are wrong in offsetting directions. DQ10b rolls the
monthly aggregate up per year and compares each year against a direct count from
the fact.

Current state: aggregate sums to 5,194,781, fact has 5,194,781 dateable rows.
Exactly equal, no tolerance.

---

## What would have to change for this to run in a validated environment?

This is the one I most want to get right, and the first part of the honest
answer is that I have not worked in a GxP or validated environment. What follows
is what I understand the gap to be, not experience of having closed it.

What this build already has that such a system would need:

- Traceability from any gold row back through silver and bronze to a manifest
  entry carrying a SHA-256 and a download timestamp.
- An audit trail of writes. Delta's transaction log is computer-generated,
  time-stamped, ordered, and does not obscure previously recorded information,
  which maps onto the audit trail expectation in 21 CFR Part 11 §11.10(e).
- Reproducibility: pinned versions, checksummed inputs, deterministic
  partition-scoped transforms, and time travel to any prior table state.
- A declared, enforced data quality rule set whose results are retained over
  time rather than overwritten.

What is missing, and it is most of what actually makes a system validated:

- No electronic signatures, and no user identity attached to any action.
- No access control and no segregation of duties.
- No validation lifecycle: no user requirements specification, no functional
  spec, no IQ/OQ/PQ, no traceability matrix from requirement through to test.
- No change control. I edit and re-run. A validated system needs an approved
  change request, an impact assessment, and re-qualification.
- No periodic review, no supplier assessment, no training records.
- `retentionDurationCheck` is disabled in my Spark config so I can VACUUM
  aggressively for the benchmark. That is precisely the kind of convenience
  setting that would need justifying, or removing, under a QMS.

So the framing I would use is that this demonstrates the engineering patterns a
validated system depends on, built deliberately outside a quality management
system. The patterns are necessary but nowhere near sufficient, and the distance
between them is the quality system itself, not more code.
