"""Plant known defects and prove the rules catch them.

Usage:
    python tests/inject_defects.py

A rule set nobody has tested is a hope, not a control. Twelve rules that have
never fired tell me nothing about whether they work - they might be silently
passing because of a typo in a column name, and I would not find out until bad
data reached gold and someone asked why the numbers moved.

So each check type gets a matched pair: a clean fixture that must pass, and a
fixture with exactly one planted defect that must be caught. Testing only the
defect would miss a rule that fails everything indiscriminately, which is just
as broken as one that catches nothing.

Fixtures are small synthetic frames rather than copies of the real tables. That
is deliberate: they are fast, they are deterministic, and a defect I planted by
hand is unambiguous - if the rule misses it, the rule is wrong, with no argument
about whether the real data happened to contain something similar.

The claim this earns is "N rules, M planted defects, M detected", which is
worth considerably more than "implemented data quality checks".
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, IntegerType, LongType, StringType, StructField,
    StructType,
)

from dq.engine import CHECKS, check_sql
from src.common.spark import get_spark

PASS, FAIL = "pass", "fail"


def ctx_for(table: str, n: int, layer: str = "silver") -> dict:
    return {"layer": layer, "table": table, "scope": "test", "row_count": n}


# --------------------------------------------------------------- fixtures ---
DEMO_SCHEMA = StructType([
    StructField("caseid", LongType()),
    StructField("primaryid", LongType()),
    StructField("caseversion", IntegerType()),
    StructField("event_month", StringType()),
    StructField("event_date_precision", StringType()),
])

DIM_SCHEMA = StructType([
    StructField("drug_key", LongType()),
    StructField("product_ndc", StringType()),
    StructField("valid_from", DateType()),
    StructField("valid_to", DateType()),
    StructField("is_current", BooleanType()),
])

import datetime as _dt  # noqa: E402


def d(s: str) -> _dt.date:
    return _dt.datetime.strptime(s, "%Y-%m-%d").date()


def demo_rows(extra=None):
    rows = [
        (1001, 100101, 1, "2024-05", "day"),
        (1002, 100201, 2, "2024-05", "day"),
        (1003, 100301, 1, "2024-06", "month"),
    ]
    return rows + (extra or [])


def dim_rows(extra=None):
    rows = [
        (-1, "UNKNOWN", d("1900-01-01"), d("9999-12-31"), True),
        (11, "12345-678", d("2026-01-01"), d("2026-06-01"), False),
        (12, "12345-678", d("2026-06-01"), d("9999-12-31"), True),
        (13, "99999-111", d("2026-01-01"), d("9999-12-31"), True),
    ]
    return rows + (extra or [])


# ------------------------------------------------------------------ cases ---
def build_cases(spark):
    """Each case: (id, description, expected_status, runner)."""
    cases = []

    # ---- DQ03 uniqueness -------------------------------------------------
    spec_unique = {"id": "DQ03", "name": "caseid unique", "check": "unique",
                   "severity": "fail", "threshold": 0, "columns": ["caseid"]}

    def run_unique(rows):
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["unique"](df, spec_unique, ctx_for("faers_demo", df.count()))

    cases.append(("DQ03-clean", "unique caseids pass", PASS,
                  lambda: run_unique(demo_rows())))
    cases.append(("DQ03-defect", "duplicated caseid is caught", FAIL,
                  lambda: run_unique(demo_rows([(1001, 100199, 2, "2024-05", "day")]))))

    # ---- DQ03b tie on caseid + caseversion --------------------------------
    spec_tie = {"id": "DQ03b", "name": "no caseid/caseversion ties",
                "check": "unique", "severity": "fail", "threshold": 0,
                "columns": ["caseid", "caseversion"]}

    def run_tie(rows):
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["unique"](df, spec_tie, ctx_for("faers_demo", df.count()))

    cases.append(("DQ03b-clean", "no version ties pass", PASS,
                  lambda: run_tie(demo_rows())))
    cases.append(("DQ03b-defect", "same case at same version is caught", FAIL,
                  lambda: run_tie(demo_rows([(1002, 100299, 2, "2024-05", "day")]))))

    # ---- DQ06 not null ----------------------------------------------------
    spec_nn = {"id": "DQ06", "name": "keys present", "check": "not_null",
               "severity": "fail", "threshold": 0,
               "columns": ["caseid", "primaryid"], "key_columns": ["caseid"]}

    def run_nn(rows):
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["not_null"](df, spec_nn, ctx_for("faers_demo", df.count()))

    cases.append(("DQ06-clean", "populated keys pass", PASS,
                  lambda: run_nn(demo_rows())))
    cases.append(("DQ06-defect", "null business key is caught", FAIL,
                  lambda: run_nn(demo_rows([(None, 100401, 1, "2024-06", "day")]))))

    # ---- DQ06 exemption ---------------------------------------------------
    # The CMS suppression exemption is itself worth testing: a null in an
    # exempt column must NOT trip the rule, or the register becomes noise.
    spec_exempt = {"id": "DQ06x", "name": "suppression exemption honoured",
                   "check": "not_null", "severity": "fail", "threshold": 0,
                   "columns": ["caseid", "event_month"],
                   "exempt": ["event_month"], "key_columns": ["caseid"]}

    def run_exempt():
        rows = demo_rows([(1004, 100401, 1, None, "day")])
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["not_null"](df, spec_exempt, ctx_for("faers_demo", df.count()))

    cases.append(("DQ06-exempt", "null in an exempt column does not fire", PASS,
                  run_exempt))

    # ---- DQ01 corrupt-record rate ----------------------------------------
    spec_rate = {"id": "DQ01", "name": "corrupt share", "check": "max_rate",
                 "severity": "warn", "expression": "event_date_precision = 'unknown'",
                 "max_pct": 10.0, "key_columns": ["caseid"]}

    def run_rate(rows):
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["max_rate"](df, spec_rate, ctx_for("faers_demo", df.count()))

    cases.append(("DQ01-clean", "corrupt share under tolerance passes", PASS,
                  lambda: run_rate(demo_rows())))
    cases.append(("DQ01-defect", "corrupt share over tolerance warns", "warn",
                  lambda: run_rate(demo_rows([
                      (2001, 200101, 1, "2024-06", "unknown"),
                      (2002, 200201, 1, "2024-06", "unknown"),
                  ]))))

    # ---- DQ04 minimum match rate -----------------------------------------
    spec_min = {"id": "DQ04", "name": "match rate floor", "check": "min_rate",
                "severity": "warn", "expression": "event_date_precision = 'day'",
                "min_pct": 60.0}

    def run_min(rows):
        df = spark.createDataFrame(rows, DEMO_SCHEMA)
        return CHECKS["min_rate"](df, spec_min, ctx_for("faers_demo", df.count()))

    cases.append(("DQ04-clean", "match rate above floor passes", PASS,
                  lambda: run_min([(1, 1, 1, "2024-05", "day"),
                                   (2, 2, 1, "2024-05", "day"),
                                   (3, 3, 1, "2024-05", "year")])))
    cases.append(("DQ04-defect", "match rate below floor warns", "warn",
                  lambda: run_min([(1, 1, 1, "2024-05", "day"),
                                   (2, 2, 1, "2024-05", "year"),
                                   (3, 3, 1, "2024-05", "year")])))

    # ---- DQ07 one current row per NDC ------------------------------------
    def run_dq07(rows):
        spark.createDataFrame(rows, DIM_SCHEMA).createOrReplaceTempView("gold_dim_drug")
        spec = {"id": "DQ07", "name": "one current row per product_ndc",
                "severity": "fail", "threshold": 0, "fail_query": """
                    SELECT product_ndc, COUNT(*) AS n FROM gold_dim_drug
                    WHERE is_current = true GROUP BY product_ndc HAVING COUNT(*) > 1
                """}
        return check_sql(spark, spec, ctx_for("dim_drug", len(rows), "gold"))

    cases.append(("DQ07-clean", "one current version per product passes", PASS,
                  lambda: run_dq07(dim_rows())))
    cases.append(("DQ07-defect", "two current versions are caught", FAIL,
                  lambda: run_dq07(dim_rows([
                      (14, "12345-678", d("2026-07-01"), d("9999-12-31"), True)]))))

    # ---- DQ08 no overlapping validity ------------------------------------
    def run_dq08(rows):
        spark.createDataFrame(rows, DIM_SCHEMA).createOrReplaceTempView("gold_dim_drug")
        spec = {"id": "DQ08", "name": "no overlapping validity",
                "severity": "fail", "threshold": 0, "fail_query": """
                    SELECT a.product_ndc FROM gold_dim_drug a JOIN gold_dim_drug b
                      ON a.product_ndc = b.product_ndc AND a.drug_key <> b.drug_key
                    WHERE a.valid_from < b.valid_to AND b.valid_from < a.valid_to
                      AND a.drug_key <> -1
                """}
        return check_sql(spark, spec, ctx_for("dim_drug", len(rows), "gold"))

    # The clean fixture is the real test of the half-open interval convention:
    # version 11 ends 2026-06-01 and version 12 starts 2026-06-01, which must
    # NOT count as an overlap.
    cases.append(("DQ08-clean", "abutting half-open intervals do not overlap", PASS,
                  lambda: run_dq08(dim_rows())))
    cases.append(("DQ08-defect", "genuinely overlapping periods are caught", FAIL,
                  lambda: run_dq08(dim_rows([
                      (15, "99999-111", d("2026-03-01"), d("2026-09-01"), False)]))))

    # ---- DQ09 referential integrity --------------------------------------
    def run_dq09(fact_keys):
        spark.createDataFrame(dim_rows(), DIM_SCHEMA) \
             .createOrReplaceTempView("gold_dim_drug")
        fact = spark.createDataFrame(
            [(int(k),) for k in fact_keys],
            StructType([StructField("drug_key", LongType())]))
        fact.createOrReplaceTempView("gold_fact_adverse_event_drug")
        spec = {"id": "DQ09", "name": "drug_key resolves", "severity": "fail",
                "threshold": 0, "fail_query": """
                    SELECT f.drug_key FROM gold_fact_adverse_event_drug f
                    LEFT JOIN gold_dim_drug d ON f.drug_key = d.drug_key
                    WHERE d.drug_key IS NULL
                """}
        return check_sql(spark, spec,
                         ctx_for("fact_adverse_event_drug", len(fact_keys), "gold"))

    cases.append(("DQ09-clean", "resolvable keys including -1 pass", PASS,
                  lambda: run_dq09([11, 12, 13, -1])))
    cases.append(("DQ09-defect", "orphaned foreign key is caught", FAIL,
                  lambda: run_dq09([11, 12, 999999])))

    # ---- DQ10 aggregate reconciliation -----------------------------------
    def run_dq10(agg_counts, fact_n):
        spark.createDataFrame(
            [(int(c),) for c in agg_counts],
            StructType([StructField("event_count", LongType())])
        ).createOrReplaceTempView("gold_agg_adverse_event_month")
        spark.createDataFrame(
            [("day",)] * fact_n,
            StructType([StructField("event_date_precision", StringType())])
        ).createOrReplaceTempView("gold_fact_adverse_event_drug")
        spec = {"id": "DQ10", "name": "aggregate reconciles", "severity": "fail",
                "threshold": 0, "fail_query": """
                    WITH a AS (SELECT SUM(event_count) n FROM gold_agg_adverse_event_month),
                         f AS (SELECT COUNT(*) n FROM gold_fact_adverse_event_drug
                               WHERE event_date_precision IN ('day','month'))
                    SELECT a.n AS aggregate_sum, f.n AS fact_rows
                    FROM a CROSS JOIN f WHERE a.n <> f.n
                """}
        return check_sql(spark, spec,
                         ctx_for("agg_adverse_event_month", sum(agg_counts), "gold"))

    cases.append(("DQ10-clean", "aggregate summing to the fact passes", PASS,
                  lambda: run_dq10([3, 4, 3], 10)))
    cases.append(("DQ10-defect", "aggregate off by one is caught", FAIL,
                  lambda: run_dq10([3, 4, 2], 10)))

    # ---- DQ13 deleted cases must not survive ------------------------------
    def run_dq13(deleted):
        spark.createDataFrame(demo_rows(), DEMO_SCHEMA) \
             .createOrReplaceTempView("silver_faers_demo")
        spark.createDataFrame(
            [(str(x),) for x in deleted],
            StructType([StructField("caseid", StringType())])
        ).createOrReplaceTempView("bronze_faers_delete")
        spec = {"id": "DQ13", "name": "no deleted cases survive", "severity": "fail",
                "threshold": 0, "fail_query": """
                    SELECT d.caseid FROM silver_faers_demo d
                    JOIN (SELECT DISTINCT CAST(caseid AS BIGINT) caseid
                          FROM bronze_faers_delete) x ON d.caseid = x.caseid
                """}
        return check_sql(spark, spec, ctx_for("faers_demo", 3))

    cases.append(("DQ13-clean", "no withdrawn cases present passes", PASS,
                  lambda: run_dq13([888888])))
    cases.append(("DQ13-defect", "surviving withdrawn case is caught", FAIL,
                  lambda: run_dq13([1002])))

    return cases


def main() -> int:
    spark = get_spark("dq_defect_injection", driver_mem="2g")
    cases = build_cases(spark)

    print("defect injection: every rule gets a clean fixture and a planted defect")
    print()

    passed = failed = 0
    planted = detected = 0
    for case_id, description, expected, run in cases:
        result = run()
        ok = result.status == expected
        if "defect" in case_id:
            planted += 1
            if ok:
                detected += 1
        mark = "ok  " if ok else "MISS"
        print(f"  {mark} {case_id:<14} expected {expected:<5} got {result.status:<5} "
              f"| {description}")
        if ok:
            passed += 1
        else:
            failed += 1

    print()
    print(f"  {passed}/{len(cases)} fixtures behaved as expected")
    print(f"  {detected}/{planted} planted defects detected")
    if failed:
        print(f"  {failed} FIXTURE(S) MISBEHAVED", file=sys.stderr)

    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
