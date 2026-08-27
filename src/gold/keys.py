"""Surrogate keys and the unknown member.

Two decisions here that are worth defending, because both go against what a
textbook star schema usually shows.

**Keys are hashed, not sequential.** The classic approach is an identity column
or row_number over the natural key. Both are stable only if the dimension is
built once and appended to forever. Mine get rebuilt - I re-run silver after
fixing a normalisation rule, and the dimension is regenerated from scratch. With
row_number, inserting one new drug alphabetically in the middle renumbers
everything after it, and every fact row that referenced those keys is silently
now pointing at a different product. Nothing would fail. The numbers would just
quietly be wrong.

A hash of the natural key does not have that failure mode: the same natural key
always produces the same surrogate, regardless of what else is in the table or
what order it was built in. The cost is that keys are large and unordered, which
matters not at all for joining.

xxhash64 rather than a cryptographic hash because this is a join key, not a
security boundary. Collisions are the only real risk, and at 64 bits over a few
hundred thousand members the probability is negligible - `assert_no_collisions`
checks it anyway rather than assuming.

**Every dimension gets an unknown member with key -1.** That is what lets
referential integrity be a hard rule (DQ09 demands zero orphans) instead of a
soft one. A fact row whose drug name never matched still gets a valid foreign
key, so it stays in the table and stays countable, rather than being dropped or
left null.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

UNKNOWN_KEY = -1
UNKNOWN_LABEL = "UNKNOWN"

# Stands in for a null when building a composite key, so that a genuine null
# and an empty string do not concatenate to the same thing and collide.
NULL_SENTINEL = "<<NULL>>"


def surrogate_key(*cols) -> "F.Column":
    """Deterministic positive surrogate from one or more natural key columns.

    Nulls are coalesced to a sentinel so that a null and an empty string do not
    collapse into the same key. The result is forced positive so it can never
    collide with the -1 unknown member.
    """
    parts = [F.coalesce(F.col(c).cast("string") if isinstance(c, str) else c.cast("string"),
                        F.lit(NULL_SENTINEL)) for c in cols]
    return F.abs(F.xxhash64(F.concat_ws("||", *parts))).cast("long")


def assert_no_collisions(df: DataFrame, key_col: str, natural_cols: list[str],
                         label: str) -> None:
    """Fail loudly if two different natural keys hashed to the same surrogate.

    Cheap to check and catastrophic to miss: a collision silently merges two
    dimension members and every fact joining to them.
    """
    n_keys = df.select(key_col).distinct().count()
    n_natural = df.select(*natural_cols).distinct().count()
    if n_keys != n_natural:
        raise AssertionError(
            f"{label}: surrogate key collision - {n_natural:,} distinct natural "
            f"keys produced only {n_keys:,} distinct surrogates"
        )


def with_unknown_member(df: DataFrame, spark, key_col: str,
                        overrides: dict | None = None) -> DataFrame:
    """Append the -1 unknown row, typed to match the dimension exactly.

    Built by taking the dimension's own schema and filling it with nulls, so it
    cannot drift out of step when a column is added later.
    """
    overrides = overrides or {}
    cols = []
    for field in df.schema.fields:
        if field.name == key_col:
            cols.append(F.lit(UNKNOWN_KEY).cast(field.dataType).alias(field.name))
        elif field.name in overrides:
            cols.append(F.lit(overrides[field.name]).cast(field.dataType).alias(field.name))
        else:
            cols.append(F.lit(None).cast(field.dataType).alias(field.name))

    unknown = spark.range(1).select(*cols)
    return df.unionByName(unknown)
