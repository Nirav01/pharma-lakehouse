# Architecture

## Flow

```mermaid
flowchart LR
  FAERS[FAERS quarterly ASCII<br/>2024Q2-2026Q1] --> B1[bronze.faers_*]
  PARTD[CMS Part D<br/>DY2023, DY2024] --> B2[bronze.partd_*]
  NDC[openFDA NDC Directory<br/>snapshots] --> B3[bronze.ndc]
  RXNAV[RxNav API] -. cached lookups .-> S2

  B1 --> S1[silver.faers_demo / drug / reac]
  B2 --> S3[silver.partd_prescriber]
  B3 --> S2[silver.drug_reference]

  S1 --> G1[gold.fact_adverse_event_drug]
  S2 --> G2[gold.dim_drug SCD2]
  S3 --> G3[gold.fact_prescriber_drug_year]

  G1 --> A1[gold.agg_adverse_event_month]
  G1 --> DQ[(meta.dq_results)]
  G2 --> DQ
  G3 --> DQ
```

## Who owns what

PySpark owns bronze and silver. That is where the heavy distributed
transformation lives, plus the RxNav API calls, and neither is a good fit for
SQL.

Gold is built **twice**, deliberately.

PySpark builds it incrementally: dimensions, an SCD2 `dim_drug` maintained with
a Delta MERGE, facts and aggregates. That is the production path, and it is what
the benchmark measures, because OPTIMIZE and Z-ORDER are Delta operations that
only exist on that side.

dbt then rebuilds the same star schema declaratively from the same silver Delta
tables, read through DuckDB's delta extension. That is where SQL modelling,
generic and singular tests, documentation and lineage pay for themselves.

The reason for building it twice is `tests/assert_dbt_gold_matches_spark_gold.sql`:
two independent implementations, one incremental and one declarative, reading
the same inputs and reconciled against each other on natural keys. One
implementation passing its own tests says much less than two implementations
agreeing. It also means a bug in the MERGE logic - which is the fiddliest code
in the repo - has somewhere to show up.

The comparison is on natural keys rather than surrogates, because Spark's
`xxhash64` and DuckDB's hashing differ. The surrogates legitimately differ; the
rows they identify must not.

## Where things physically live

| What | Where | Why |
|---|---|---|
| Repo and code | `C:\Nirav\Personal_project\pharma-lakehouse-build` | Edited on Windows, versioned with git |
| Spark, Java, Python | WSL2 Ubuntu 24.04 | See below |
| `data/`, `warehouse/` | `~/pharma-data` on WSL ext4 | Throughput |

### Why the whole thing runs in WSL rather than native Windows

I started this on Windows and moved it, for a reason worth writing down.

Spark writing Delta to a local filesystem goes through Hadoop's `NativeIO`,
which on Windows needs `winutils.exe` and `hadoop.dll`. Neither ships with Spark
or Hadoop. They exist only in unofficial third-party GitHub repositories, and
installing unsigned binaries from an unofficial source to make a data pipeline
work is not a trade I wanted to make, on a laptop or anywhere else.

Two smaller things pushed the same way: the dbt-on-Spark route needs
`start-thriftserver.sh`, which is a shell script, and Airflow's official
deployment is a Docker Compose stack that assumes Linux paths throughout.

The storage split matters for one specific reason. WSL can reach the Windows
filesystem through `/mnt/c`, but that goes over the 9P protocol and is roughly
an order of magnitude slower than ext4. Since section 9 of my plan is a
benchmark measuring partitioning and Z-ordering, running it across a filesystem
bridge would have measured the bridge. Code lives on `/mnt/c` because reading a
few kilobytes of Python is free; data lives on ext4 because that is what the
benchmark is actually about.

### Java

Spark 3.5.1 supports Java 8u371+, 11 and 17. This machine had JDK 21 (too new,
outside the supported matrix) and JDK 1.8.0_202 (too old, predates the 8u371
floor). So `scripts/setup_wsl.sh` unpacks a checksum-verified Temurin 17 into
`~/.jdks` and `scripts/env.sh` points `JAVA_HOME` at it.

It is deliberately a tarball under `$HOME` rather than an apt package: no sudo,
no system-wide change, and the exact JDK build is pinned, which is one less
thing that can drift between runs.

## Version pins, and why each one is pinned

| Package | Pin | Reason |
|---|---|---|
| `pyspark` | 3.5.1 | Base |
| `delta-spark` | 3.2.0 | Must match the Spark minor version. A mismatch surfaces as an opaque `NoSuchMethodError` deep inside a write, not at import time. |
| `pandas` | 2.2.3 | pip resolves pandas 3.x, which PySpark 3.5.1 was not built against. Breaks `toPandas()` and pandas UDFs at runtime. |
| `pyarrow` | 15.0.2 | Same story. pip resolves 25.x, far beyond what Spark 3.5 tests against. |
| Python | 3.12.3 | Ubuntu 24.04 ships only 3.12; 3.11 would need a third-party PPA. This is the one pin I would revisit first if something behaves oddly. |

The pandas and pyarrow pins are the ones I would not have predicted. Both
installed cleanly and both would have failed hours later inside a job, which is
the worst possible time to find out.

## Spark configuration choices

Set in `src/common/spark.py`, imported everywhere. Nothing builds its own
session, because a config that drifts between jobs makes the benchmark
meaningless and makes a failure impossible to attribute.

- `spark.sql.shuffle.partitions=64`. The default is 200, which is wrong for a
  single machine - it produces tiny files and inflates task overhead. This box
  has 16 cores, so 64 is 4 per core.
- `spark.driver.memory=8g`, inside an 11 GB WSL cap set in `.wslconfig`. WSL
  defaults to half of host RAM, which was 7 GB and not enough headroom.
- `spark.sql.session.timeZone=UTC`. FAERS dates carry their own precision flag,
  and pinning the session timezone keeps a load reproducible regardless of host
  locale. For an audit trail that is the difference between a reproducible
  result and one that depends on where the machine is.
- `parquet.datetimeRebaseModeInWrite=EXCEPTION`. Ambiguous pre-Gregorian dates
  should fail loudly rather than be silently rebased. A bad FAERS date is a data
  quality finding, and I want it raised, not corrected behind my back.
- `retentionDurationCheck.enabled=false`. Needed so the benchmark can VACUUM
  below the 7-day default retention. Safe here only because nothing reads these
  tables concurrently, and it would be wrong on a shared cluster. Noted in
  `questions.md` as exactly the sort of convenience setting a regulated
  environment would make me justify.
