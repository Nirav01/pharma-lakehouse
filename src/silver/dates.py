"""FAERS date resolution.

FAERS dates arrive as YYYYMMDD, YYYYMM or YYYY in the same column, depending on
how much the reporter knew. Some tables carry a companion precision flag and
some do not, so the precision has to be inferred from the string itself.

The temptation is to coerce everything to a date and move on. Coercing "2023"
to 2023-01-01 invents a January event that nobody reported, and once that is in
a monthly aggregate there is no way to tell it from a real one. In a safety
dataset that is how you end up with a seasonal pattern that is purely an
artefact of your own parser.

So I keep three columns instead:

    <name>_date             nullable date, null where precision is worse than month
    <name>_date_precision   day | month | year | unknown
    <name>_date_raw         exactly what arrived

Downstream, the monthly aggregate counts only day and month precision, and
reports the excluded share rather than hiding it.

## What the data actually turned out to be

Worth recording, because it is not what I expected going in. Measured across
2,819,268 cases in 2024Q2-2026Q1 (see scripts/inspect_faers_dates.py):

    day        1,218,251   43.21%
    unknown    1,601,017   56.79%
    month              0
    year               0

Two findings.

**No partial dates occur at all in these quarters.** `event_dt` is either a full
eight-digit date or it is absent. The month and year branches below are
therefore currently dead code against this data. I have kept them: FAERS has
shipped partial dates historically, the handling is tested, and the alternative
is discovering the gap the quarter it comes back.

**The 56.79% is missingness, not imprecision.** 1,600,861 of those 1,601,017
rows are outright NULL - the reporter never gave an event date. That is a
property of spontaneous reporting, not a parsing failure, and it is why over
half the fact rows cannot enter a monthly aggregate. The remaining 156 are dates
before FAERS existed (19600101, 19500101 and similar), which the year check
below classifies as unusable.

Reporting that share honestly matters more than the parsing does. An analysis of
"adverse events per month" over this data silently describes the 43% of cases
where somebody filled in a date field.
"""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

PRECISION_DAY = "day"
PRECISION_MONTH = "month"
PRECISION_YEAR = "year"
PRECISION_UNKNOWN = "unknown"

# FAERS began in 1968 and a date in the future is a data entry error, not a
# prediction. Anything outside this window is treated as unusable rather than
# silently accepted, and DQ picks it up.
MIN_YEAR = 1968
MAX_YEAR = 2100


def _digits(col: Column) -> Column:
    """Strip anything that is not a digit. Some values arrive with stray
    punctuation or whitespace."""
    return F.regexp_replace(F.coalesce(col.cast("string"), F.lit("")), r"[^0-9]", "")


def date_precision(col: Column) -> Column:
    """Classify by length, then sanity-check the year.

    Length alone is not enough: '00000000' is eight digits and means nothing.
    """
    d = _digits(col)
    year = F.substring(d, 1, 4).cast("int")
    year_ok = year.between(MIN_YEAR, MAX_YEAR)

    return (
        F.when(~year_ok, F.lit(PRECISION_UNKNOWN))
        .when(F.length(d) == 8, F.lit(PRECISION_DAY))
        .when(F.length(d) == 6, F.lit(PRECISION_MONTH))
        .when(F.length(d) == 4, F.lit(PRECISION_YEAR))
        .otherwise(F.lit(PRECISION_UNKNOWN))
    )


def parse_date(col: Column) -> Column:
    """Resolve to a real date only where the source justifies one.

    Day precision parses fully. Month precision resolves to the first of the
    month, which is a deliberate and documented choice: it is precise enough for
    a monthly grain, which is the only grain that consumes it. Year and unknown
    resolve to null, because there is no month to place them in.

    to_date returns null on an impossible date such as 20240231, so a bad day
    degrades to null rather than silently rolling into March.
    """
    d = _digits(col)
    prec = date_precision(col)

    return (
        F.when(prec == PRECISION_DAY, F.to_date(d, "yyyyMMdd"))
        .when(prec == PRECISION_MONTH, F.to_date(F.concat(d, F.lit("01")), "yyyyMMdd"))
        .otherwise(F.lit(None).cast("date"))
    )


def resolved_date_columns(df, source_col: str, name: str):
    """Attach the three-column treatment for one FAERS date field.

    Naming is `<name>_date`, `<name>_date_precision`, `<name>_date_raw`, so that
    the precision and raw columns read as qualifiers on the date rather than as
    separate fields. Passing name="event" yields event_date,
    event_date_precision, event_date_raw.
    """
    col = F.col(source_col)
    return (
        df
        .withColumn(f"{name}_date_raw", col.cast("string"))
        .withColumn(f"{name}_date_precision", date_precision(col))
        .withColumn(f"{name}_date", parse_date(col))
    )


def event_month(date_col: str = "event_date") -> Column:
    """Partition key for silver and the grain of the monthly aggregate.

    Rows with no resolvable date get 'unknown' rather than being dropped, so the
    partition set stays complete and the excluded share stays countable.
    """
    return F.coalesce(F.date_format(F.col(date_col), "yyyy-MM"), F.lit("unknown"))
