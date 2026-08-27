# Benchmark: what partitioning, compaction and Z-ordering actually buy

Five physical layouts of the same gold fact table, three query shapes chosen to
behave differently from each other.

| Config | Layout |
|---|---|
| A | unpartitioned, no OPTIMIZE, files as written |
| B | partitioned by `event_month` |
| C | B plus `OPTIMIZE` compaction |
| D | C plus `ZORDER BY (drug_key, reporter_country)` |
| E | C plus `ZORDER BY (product_ndc, reporter_country)` |

A-D are the four configurations I planned. **E was added after seeing the A-D
results**, to test a specific hypothesis they raised: that Z-ordering on
`drug_key` achieved nothing because that key is a hash, and hashes have no
locality for min/max statistics to exploit. E orders on the natural key instead.
It is a follow-up experiment, not a fifth option I was choosing between.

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

From `bench/results.csv`. Five runs per query, first discarded, median reported.
11,337,833-row fact table. Bytes and files scanned come from the Spark SQL REST
API, not from what is on disk.

| Config | Layout | Files | Size | Avg file |
|---|---|---|---|---|
| A | unpartitioned, as written | 200 | 293.2 MB | 1.47 MB |
| B | partitioned by `event_month` | **4,649** | 357.8 MB | **0.08 MB** |
| C | B + OPTIMIZE | **485** | 302.4 MB | 0.62 MB |
| D | C + ZORDER (`drug_key`, `reporter_country`) | 485 | 302.6 MB | 0.62 MB |
| E | C + ZORDER (`product_ndc`, `reporter_country`) | 485 | 302.6 MB | 0.62 MB |

### Q1 — one month, one drug

| Config | Median | Bytes scanned | Files scanned |
|---|---|---|---|
| A | 0.463 s | 176.2 MiB | 37 |
| B | 0.212 s | **11.1 MiB** | 3 |
| C | 0.215 s | 11.0 MiB | 1 |
| D | 0.187 s | 11.0 MiB | 1 |
| E | 0.178 s | 11.0 MiB | 1 |

Partition pruning does essentially all the work: **176.2 MiB down to 11.1 MiB, a
16x reduction in bytes read**, purely from B. Everything after that is
rounding. Prediction correct.

### Q2 — full history, one drug

| Config | Median | Bytes scanned | Files scanned |
|---|---|---|---|
| A | 0.819 s | 293.2 MiB | 200 |
| B | 1.712 s | 347.6 MiB | 3,525 |
| C | 0.568 s | 301.5 MiB | 393 |
| D | 0.550 s | 301.8 MiB | **393** |
| E | 0.685 s | 301.2 MiB | **335** |

**I predicted this is where Z-ordering would earn its keep. It did not, and the
reason is my own design decision.**

Config D skipped **zero** files: 393 scanned out of 393, identical to plain
compaction. Z-order skips files using per-file min/max statistics, which only
works when similar values sit near each other on disk. `drug_key` is
`xxhash64` of the natural key - chosen deliberately in `src/gold/keys.py` so
dimensions survive a rebuild without renumbering - and a hash is uniformly
distributed by construction. Every file's `[min, max]` spans nearly the whole
key space, so nothing can ever be excluded.

Config E exists to test exactly that. Z-ordering on `product_ndc`, the natural
key, skipped **58 of 393 files (14.8%)**. So the mechanism does work, and the
hash was the thing defeating it.

But look at the bytes: 301.2 MiB against D's 301.8 MiB. Skipping 15% of files
bought 0.2% of bytes, and E was *slower* in wall clock (0.685 s vs 0.550 s). The
skipped files were the small ones. At this table size and this query shape,
Z-ordering is not worth its OPTIMIZE cost either way.

### Q3 — full scan, group by month

| Config | Median | Bytes scanned | Files scanned |
|---|---|---|---|
| A | 0.737 s | 293.2 MiB | 200 |
| B | 1.833 s | 357.8 MiB | 4,649 |
| C | 0.495 s | 302.4 MiB | 485 |
| D | 0.467 s | 302.6 MiB | 485 |
| E | 0.474 s | 302.6 MiB | 485 |

A full scan reads everything by definition, so Z-order does nothing at all -
D and E are within noise of C. Compaction is the whole story: **4,649 files down
to 485, and 1.833 s down to 0.495 s**. Prediction correct.

---

## What I got wrong, and the finding I did not expect

**Wrong:** I predicted Z-order would be the main win on Q2. It contributed
nothing on the hashed key and almost nothing on the natural key.

**Unexpected, and the more useful result: partitioning on its own made things
worse.** Config B is *slower than doing nothing* on both Q2 (1.712 s vs 0.819 s)
and Q3 (1.833 s vs 0.737 s), and it reads **more** bytes than the unpartitioned
table (357.8 MiB vs 293.2 MiB).

The cause is visible in the layout table: partitioning by `event_month` across
~790 months produced 4,649 files averaging 0.08 MB. That is the small-file
problem, and per-file overhead - opening, reading footers, planning - swamps any
benefit once a query has to touch most partitions. Partitioning helped Q1
enormously and hurt everything else.

**So the honest ranking of what actually mattered here:**

1. **Compaction.** Largest and most reliable effect, on every query shape.
2. **Partitioning.** Huge on the query that filters the partition column, a net
   negative on those that do not.
3. **Z-ordering.** Negligible, and structurally incapable of helping on a hashed
   surrogate key.

## A vs D, the headline comparison

| Query | A median | D median | Speedup | A bytes | D bytes |
|---|---|---|---|---|---|
| Q1 | 0.463 s | 0.187 s | **2.47x** | 176.2 MiB | 11.0 MiB |
| Q2 | 0.819 s | 0.550 s | 1.49x | 293.2 MiB | 301.8 MiB |
| Q3 | 0.737 s | 0.467 s | 1.58x | 293.2 MiB | 302.6 MiB |

Note that D reads **more** bytes than A on Q2 and Q3 while being faster. That is
not a contradiction and it is worth understanding: compaction rewrote the data
into fewer, larger files, which changed compression slightly, so total bytes
went up marginally while the number of file operations collapsed. The wall-clock
win is per-file overhead, not volume.

It is also the clearest illustration of why both metrics are reported. Bytes
scanned alone would say D is worse than A on two of three queries. Wall clock
alone would hide the 16x volume reduction on Q1. Neither number is sufficient by
itself.

## The trade-off I now have measured

`src/gold/keys.py` uses hashed surrogate keys so that rebuilding a dimension
does not renumber every key and silently repoint every fact row. I still think
that is the right call for this pipeline, which gets rebuilt constantly.

The cost was previously an assumption. It is now a number: **Z-ordering on that
key skips 0 files, where the natural key skips 58 of 393.** In a workload where
Z-order genuinely paid - a much larger table, a highly selective predicate on
the clustering column - that would be a real reason to carry a natural key
alongside the surrogate, or to cluster on the natural key instead.
