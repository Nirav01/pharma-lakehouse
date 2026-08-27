"""Declarative data quality engine.

The rules live in YAML (`dq/checks_*.yml`) and this executes them. I went back
and forth on Soda Core here and chose to write the runner instead, for two
reasons: the Soda Python API has moved between versions so a snippet that works
today may not next release, and more importantly every rule in my register maps
onto a handful of shapes that are a few lines of Spark each. What matters is
that the rules are declarative, catalogued in `rules_register.md` and enforced
by the DAG - not which library does the enforcing.

Every check produces one `dq_results` row whatever the outcome, including
passes. A table that only records failures cannot answer "was this rule even
running last month", which is the question that actually matters when you find
bad data downstream.

Severity semantics:
    fail  -> status fail, and the runner exits non-zero so the DAG task fails
             and downstream tasks do not run
    warn  -> status warn, recorded, pipeline continues
"""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType, DoubleType, LongType, StringType, StructField, StructType,
    TimestampType, DateType,
)

from src.common.io import append_delta, delta_exists, read_delta, table_path

RESULTS_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_ts", TimestampType(), False),
    StructField("logical_date", DateType(), True),
    StructField("layer", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("rule_id", StringType(), False),
    StructField("rule_name", StringType(), True),
    StructField("rule_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("partition_scope", StringType(), True),
    StructField("rows_scanned", LongType(), True),
    StructField("rows_failed", LongType(), True),
    StructField("fail_pct", DoubleType(), True),
    StructField("threshold", StringType(), True),
    StructField("status", StringType(), False),
    StructField("sample_failing_keys", ArrayType(StringType()), True),
    StructField("detail", StringType(), True),
])

SAMPLE_LIMIT = 5


def results_path() -> str:
    return table_path("meta", "dq_results")


@dataclass
class CheckResult:
    rule_id: str
    rule_name: str
    rule_type: str
    severity: str
    layer: str
    table_name: str
    partition_scope: str
    rows_scanned: int
    rows_failed: int
    threshold: str
    status: str
    sample_failing_keys: list = field(default_factory=list)
    detail: str | None = None

    @property
    def fail_pct(self) -> float:
        return round(100.0 * self.rows_failed / self.rows_scanned, 6) if self.rows_scanned else 0.0


# --------------------------------------------------------------- helpers ----
def _samples(df: DataFrame, cols: list[str]) -> list[str]:
    """A few failing keys, so an exception report is actionable rather than just
    a count. Deliberately capped - this goes in an audit table, not a dump.

    Indexes by position rather than selecting by name. A perfectly legitimate
    fail_query can return two columns with the same name - `SELECT a.n, f.n FROM
    a CROSS JOIN f` is the obvious way to write a reconciliation check - and
    selecting by name there raises AMBIGUOUS_REFERENCE. The sampler is a
    convenience; it must never be the thing that breaks a rule.
    """
    names = df.columns
    wanted = [c for c in cols if names.count(c) == 1] or names[:2]
    idx = [names.index(c) for c in wanted]
    rows = df.take(SAMPLE_LIMIT)
    return ["|".join("" if r[i] is None else str(r[i]) for i in idx) for r in rows]


def _verdict(rows_failed: int, threshold: float, severity: str,
             comparison: str = "lte") -> str:
    """Compare against the threshold, then translate to a status."""
    if comparison == "lte":
        passed = rows_failed <= threshold
    elif comparison == "gte":
        passed = rows_failed >= threshold
    else:
        passed = rows_failed == threshold
    if passed:
        return "pass"
    return "fail" if severity == "fail" else "warn"


# ------------------------------------------------------------ check types ---
def check_unique(df: DataFrame, spec: dict, ctx: dict) -> CheckResult:
    """No duplicate combinations of the given columns."""
    cols = spec["columns"]
    dupes = (df.groupBy(*cols).count().filter(F.col("count") > 1))
    n_dupe_groups = dupes.count()
    scanned = ctx["row_count"]
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"], rule_type="uniqueness",
        severity=spec.get("severity", "fail"), layer=ctx["layer"],
        table_name=ctx["table"], partition_scope=ctx["scope"],
        rows_scanned=scanned, rows_failed=n_dupe_groups,
        threshold=str(spec.get("threshold", 0)),
        status=_verdict(n_dupe_groups, float(spec.get("threshold", 0)),
                        spec.get("severity", "fail")),
        sample_failing_keys=_samples(dupes, cols),
    )


def check_not_null(df: DataFrame, spec: dict, ctx: dict) -> CheckResult:
    """Required columns carry a value.

    `exempt` exists for CMS suppression: Tot_Benes is blank wherever the count
    is 1-10, by design, and a rule that fires on it every single run would train
    me to ignore the whole register.
    """
    cols = [c for c in spec["columns"] if c not in spec.get("exempt", [])]
    cols = [c for c in cols if c in df.columns]
    if not cols:
        return CheckResult(
            spec["id"], spec["name"], "completeness", spec.get("severity", "fail"),
            ctx["layer"], ctx["table"], ctx["scope"], ctx["row_count"], 0,
            str(spec.get("threshold", 0)), "pass",
            detail="no applicable columns present",
        )
    cond = F.lit(False)
    for c in cols:
        cond = cond | F.col(c).isNull()
    bad = df.filter(cond)
    n_bad = bad.count()
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"], rule_type="completeness",
        severity=spec.get("severity", "fail"), layer=ctx["layer"],
        table_name=ctx["table"], partition_scope=ctx["scope"],
        rows_scanned=ctx["row_count"], rows_failed=n_bad,
        threshold=str(spec.get("threshold", 0)),
        status=_verdict(n_bad, float(spec.get("threshold", 0)),
                        spec.get("severity", "fail")),
        sample_failing_keys=_samples(bad, spec.get("key_columns", cols)),
        detail=f"checked {cols}, exempt {spec.get('exempt', [])}",
    )


def check_rate(df: DataFrame, spec: dict, ctx: dict) -> CheckResult:
    """A share of rows matching an expression must stay under a percentage."""
    bad = df.filter(F.expr(spec["expression"]))
    n_bad = bad.count()
    scanned = ctx["row_count"]
    pct = 100.0 * n_bad / scanned if scanned else 0.0
    limit = float(spec["max_pct"])
    severity = spec.get("severity", "warn")
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"],
        rule_type=spec.get("type_label", "conformance"), severity=severity,
        layer=ctx["layer"], table_name=ctx["table"], partition_scope=ctx["scope"],
        rows_scanned=scanned, rows_failed=n_bad,
        threshold=f"<= {limit}%",
        status="pass" if pct <= limit else ("fail" if severity == "fail" else "warn"),
        sample_failing_keys=_samples(bad, spec.get("key_columns", [])),
    )


def check_min_rate(df: DataFrame, spec: dict, ctx: dict) -> CheckResult:
    """A share of rows matching an expression must stay above a floor.

    The mirror of check_rate, used for match rates where a *drop* is the signal.
    """
    good = df.filter(F.expr(spec["expression"]))
    n_good = good.count()
    scanned = ctx["row_count"]
    pct = 100.0 * n_good / scanned if scanned else 0.0
    floor = float(spec["min_pct"])
    severity = spec.get("severity", "warn")
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"],
        rule_type=spec.get("type_label", "conformance"), severity=severity,
        layer=ctx["layer"], table_name=ctx["table"], partition_scope=ctx["scope"],
        rows_scanned=scanned, rows_failed=scanned - n_good,
        threshold=f">= {floor}%",
        status="pass" if pct >= floor else ("fail" if severity == "fail" else "warn"),
        detail=f"observed {pct:.4f}%",
    )


def check_sql(spark: SparkSession, spec: dict, ctx: dict) -> CheckResult:
    """Arbitrary failing-rows query, for anything the shapes above cannot express.

    The query must return the offending rows; zero rows is a pass. Used for
    referential integrity, SCD2 overlap and the aggregate reconciliation, all of
    which span more than one table.
    """
    bad = spark.sql(spec["fail_query"])
    n_bad = bad.count()
    severity = spec.get("severity", "fail")
    return CheckResult(
        rule_id=spec["id"], rule_name=spec["name"],
        rule_type=spec.get("type_label", "custom"), severity=severity,
        layer=ctx["layer"], table_name=ctx["table"], partition_scope=ctx["scope"],
        rows_scanned=ctx.get("row_count", 0), rows_failed=n_bad,
        threshold=str(spec.get("threshold", 0)),
        status=_verdict(n_bad, float(spec.get("threshold", 0)), severity),
        sample_failing_keys=_samples(bad, bad.columns[:2]) if n_bad else [],
    )


CHECKS: dict[str, Callable] = {
    "unique": check_unique,
    "not_null": check_not_null,
    "max_rate": check_rate,
    "min_rate": check_min_rate,
    "sql": check_sql,
}


# ------------------------------------------------------------- persistence --
def write_results(spark: SparkSession, results: list[CheckResult],
                  run_id: str, logical_date: date | None) -> None:
    """Append only. This table is the audit trail of data quality over time;
    overwriting it would destroy exactly the thing that makes it useful."""
    now = datetime.now(timezone.utc)
    rows = [
        (run_id, now, logical_date, r.layer, r.table_name, r.rule_id, r.rule_name,
         r.rule_type, r.severity, r.partition_scope, int(r.rows_scanned),
         int(r.rows_failed), r.fail_pct, r.threshold, r.status,
         r.sample_failing_keys, r.detail)
        for r in results
    ]
    df = spark.createDataFrame(rows, schema=RESULTS_SCHEMA)
    append_delta(df, results_path(), partition_by="logical_date")


def new_run_id() -> str:
    return f"dq_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:8]}"
