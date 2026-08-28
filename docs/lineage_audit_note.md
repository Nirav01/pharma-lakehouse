# Lineage, audit trail and reproducibility

## Why I wrote this

I have not worked in a GxP or validated environment. I built this note because
I wanted to understand what a regulated pipeline actually requires, and the
honest way to do that is to build the engineering patterns, then write down
precisely which ones I have and which ones I do not.

Section 4 is the important part. If you only read one section, read that one.

---

## 1. What traceability means here

Every row in gold can be walked back to the bytes it came from.

```
gold.fact_adverse_event_drug
  -> silver.faers_demo / faers_drug     (business keys preserved)
    -> bronze.faers_*                   (_source_file, _file_hash, _batch_id, _load_ts)
      -> data/_manifest.csv             (url, sha256, bytes, downloaded_at)
        -> the file as published by FDA
```

The link that makes this real rather than decorative is `_file_hash`. Every
download is SHA-256'd as it lands and recorded in `data/_manifest.csv` with its
URL, byte count and download timestamp. That hash is stamped onto every bronze
row. So for any gold row I can name the exact file it derived from, and verify
that file has not changed since.

`_row_hash` sits alongside it: a SHA-256 over the business columns of each
bronze row. It detects the same file being loaded twice regardless of any
declared business key, which is a different question from "is this adverse event
case a duplicate" - and I wanted both answerable.

`_batch_id` identifies the pipeline invocation. Combined with `_load_ts` it
answers "which run produced this row, and when".

---

## 2. What the Delta transaction log gives me

Every write to a Delta table appends a commit to `_delta_log`. `DESCRIBE
HISTORY` returns that log as an ordered, immutable record: version, timestamp,
operation, operation parameters, and the predicate for a partition-scoped
overwrite.

Mapped against the audit trail expectation in **21 CFR Part 11 §11.10(e)** -
"use of secure, computer-generated, time-stamped audit trails to independently
record the date and time of operator entries and actions that create, modify, or
delete electronic records ... record changes shall not obscure previously
recorded information":

| Requirement | What Delta provides | Gap |
|---|---|---|
| Computer-generated | Written by the engine, not by my code | none |
| Time-stamped | Commit timestamp per version | none |
| Records create / modify / delete | Operation and parameters per commit | none |
| Does not obscure prior information | Prior versions remain readable via time travel | Until `VACUUM` removes the underlying files |
| Independently recorded | - | **No operator identity.** The log records *what* happened, never *who*. |

Those last two are real gaps, not quibbles.

Time travel lets me reconstruct any prior state of a table, which is genuinely
useful for reproducing an old result. But `VACUUM` permanently deletes the files
those older versions point at, and I have **already run it**: reclaiming 9.26 GB
across the warehouse with a zero-hour retention, because the WSL disk was down
to 4 GB free and the benchmark needed room.

That is worth being blunt about rather than describing hypothetically. After
that VACUUM, `DESCRIBE HISTORY` still lists every prior version, and reading
most of them now fails, because the data files are gone. The log is intact and
the data it references is not. An audit trail with that property is a weaker
thing than it appears from the log alone.

It was only possible because `retentionDurationCheck` is disabled in
`src/common/spark.py`. The seven-day default exists to stop exactly this, plus
the concurrent-reader hazard where another session holding an older snapshot has
its files deleted underneath it. Safe here only because nothing else reads these
tables while it runs.

In a regulated setting the honest sequence would be the reverse of what I did:
establish the retention requirement first, size the storage to meet it, and
treat "I need disk space" as a capacity problem rather than a reason to shorten
an audit trail. `scripts/vacuum_tables.py` states this in its own docstring so
that whoever runs it next has to read it.

And there is no user identity anywhere in this system, because there are no
users. Everything runs as me, on my laptop. An audit trail that cannot attribute
an action to a person is not an audit trail in the Part 11 sense.

---

## 3. Where the design supports ALCOA+

- **Attributable** - partial. Every row carries `_batch_id`, `_source_file` and
  `_file_hash`, so it is attributable to a *run and a source*. It is not
  attributable to a *person*, which is what the principle actually asks for.
- **Legible** - the data dictionary gives every gold column a grain statement,
  a source column and the transformation applied.
- **Contemporaneous** - `_load_ts` is set at load time by the engine, and the
  manifest records the download timestamp from the moment the bytes arrived.
- **Original** - bronze is immutable and lands everything as strings with
  nothing dropped, including rows the parser could not handle. The original is
  preserved, so every downstream decision can be re-derived rather than redone.
- **Accurate** - twelve enforced rules with results retained in an append-only
  `dq_results` table, and defect injection tests proving the rules actually
  catch what they claim to.
- **Complete** - nothing is filtered out silently. Unmatched drug names resolve
  to an unknown member rather than disappearing, and corrupt records are counted
  rather than dropped.
- **Consistent** - the session is pinned to UTC and transforms are deterministic
  and partition-scoped, so a rerun produces the same output.
- **Enduring / Available** - Delta on disk with a transaction log, readable by
  anything that speaks Delta.

---

## 4. What is deliberately out of scope

This is the section that matters, and I would rather over-state the gap than
under-state it.

**This is not a validated system, and building it did not teach me to run one.**
It demonstrates engineering patterns that a validated system would depend on.
The patterns are necessary. They are nowhere near sufficient. What is missing is
most of what the word "validated" actually refers to:

- **No electronic signatures.** Nothing in Part 11 subpart C is implemented.
- **No access control and no segregation of duties.** One person, one laptop,
  full write access to every layer. The person who writes the transformation is
  the person who approves it, which is exactly what segregation of duties
  exists to prevent.
- **No validation lifecycle.** No user requirements specification, no functional
  specification, no design specification, no IQ, no OQ, no PQ, and no
  traceability matrix binding requirements to tests.
- **No change control.** I edit a file and re-run it. A validated system needs a
  raised change request, an impact assessment, an approval, and re-qualification
  of the affected scope.
- **No periodic review, no supplier assessment, no training records.**
- **No formal deviation or CAPA process.** When a DQ rule fails here, it writes
  a row to a table. In a regulated environment a genuine data integrity breach
  triggers an investigation with a documented root cause and corrective action.
- **Convenience settings that would not survive review.** `retentionDurationCheck`
  is disabled. The pipeline runs with no resource isolation. Dependencies are
  pinned but not vendored, so a rebuild depends on PyPI and Maven Central still
  serving the same artefacts.

**On the data itself.** FAERS is a spontaneous reporting system with no
denominator, well-documented reporting bias, and duplicate and incomplete
reports by design. It supports counting what was reported. It does not support
incidence, causality or safety signal determination, and no output of this
pipeline should be read as clinical evidence. Medicare Part D is aggregated by
CMS before publication and is not claim-level data.

**If asked in an interview whether I have worked under 21 CFR Part 11, the
answer is no.** What I can talk about is why I built lineage the way I did, what
Delta's transaction log does and does not give you, and why the gap between a
reproducible pipeline and a validated system is a quality management system
rather than more code.
