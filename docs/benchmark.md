# Benchmark: what partitioning, compaction and Z-ordering actually buy

Four physical layouts of the same gold fact table, three query shapes chosen to
behave differently from each other.

| Config | Layout |
|---|---|
| A | unpartitioned, no OPTIMIZE, files as written |
| B | partitioned by `event_month` |
| C | B plus `OPTIMIZE` compaction |
| D | C plus `ZORDER BY (drug_key, reporter_country)` |

| Query | Shape | What I expect to dominate |
|---|---|---|
| Q1 | one month, one drug | Partition pruning, with file skipping on top |
| Q2 | full history, one drug | Z-order — the predicate never touches the partition column, so partitioning cannot help |
| Q3 | full scan, group by month | File count and average file size. A full scan reads everything by definition, so I expect Z-order to do **nothing** here |

Predictions are recorded in `questions.md` before the run, so being wrong is
visible rather than quietly edited away afterwards.

---

## Protocol

- **Fresh Spark session per configuration.** Nothing carries over between them —
  no cached plans, no warmed executors.
- **`spark.catalog.clearCache()` before every individual run.**
- **N runs per query, first discarded as warm-up, median reported.** Min and max
  are recorded too, so the spread is visible rather than hidden behind a single
  number.
- **Wall clock and bytes scanned and files scanned.** The latter two come from
  the Spark SQL REST API (`/api/v1/applications/{id}/sql`), not from estimating
  file sizes on disk — the question is what the engine actually touched after
  pruning and skipping, not what exists.
- **File count and average file size recorded per configuration**, because that
  is the mechanism compaction operates through and Q3's result should be
  explicable by it.

## The confound, stated rather than hidden

**The OS page cache warms across runs and I cannot control it on a laptop.**
After the first read of a table, subsequent reads of the same files come from
RAM rather than disk. Discarding the warm-up run and taking a median reduces
this. It does not remove it.

So: **wall clock here is indicative, bytes scanned is authoritative.** Bytes
scanned is a property of the query plan and the file layout — it is what the
engine decided it needed to read — and it does not move because something
happened to be cached. Every timing in the results is reported alongside it.

Where the two tell different stories, believe bytes scanned. If config D reads a
tenth of the bytes but shows only a small time improvement, the honest reading is
that the layout is working and the machine is I/O-cached, not that Z-ordering
failed.

This is the same discipline as naming a confound in any other experiment. A
benchmark that quietly reports its most flattering number is not a measurement,
it is marketing.

## Other limits worth naming

- **Single machine, 16 cores, 11 GB.** No cluster, no network shuffle, no object
  storage latency. Results here should not be extrapolated to a distributed
  deployment, where network I/O usually dominates and file skipping matters
  considerably more.
- **`spark.sql.shuffle.partitions = 64`**, tuned for this machine rather than
  left at the default 200. Q3 is the query most sensitive to that choice.
- **Delta statistics are collected on the first 32 columns by default.** Z-order
  only skips files using columns that have statistics, so the ordering columns
  need to be inside that window for it to do anything at all.
- **One run of the suite on one machine.** These numbers describe this laptop.

---

## Results

*Populated from `bench/results.csv` by `bench/run_benchmark.py`. Not typed in by
hand — if the table below and the csv disagree, the csv is right.*

**Pending — the benchmark runs after gold is built.**

### A vs D, by query

| Query | Config A median | Config D median | Speedup | A bytes read | D bytes read |
|---|---|---|---|---|---|
| Q1 | pending | pending | pending | pending | pending |
| Q2 | pending | pending | pending | pending | pending |
| Q3 | pending | pending | pending | pending | pending |

### Layout characteristics

| Config | Files | Total size | Average file size |
|---|---|---|---|
| A | pending | pending | pending |
| B | pending | pending | pending |
| C | pending | pending | pending |
| D | pending | pending | pending |

### Interpretation

*Written after the numbers exist, not before.*
