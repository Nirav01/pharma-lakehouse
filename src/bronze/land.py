"""Generic bronze landing.

Four rules I decided to hold myself to in this layer, because the whole point of
having a bronze at all is that it is the thing I can go back to when I get
silver wrong:

  1. Everything lands as a string. No casts, no parsing, no filtering. If a
     value is garbage it lands as garbage, and silver gets to decide what that
     means.
  2. Nothing is dropped. Rows the parser cannot handle land in _corrupt_record
     and get counted. A pipeline that silently loses rows is worse than one that
     fails, because I would never find out.
  3. Every row carries where it came from: source system, file, file hash,
     batch, load timestamp.
  4. Re-running a partition is a no-op on every other partition. That is what
     replaceWhere buys, and it is what makes the Airflow backfill safe.

The awkward bit here is FAERS. It is dollar-delimited, its free text contains
unbalanced double quotes and stray high bytes, and header casing has drifted
across quarters. Rather than let Spark infer, I read the header myself and build
an all-string schema from it, which also puts the corrupt-record column in the
right place.

I had expected a trailing delimiter producing a phantom final column, because
that is a common FAERS complaint. Checking 2024Q2 directly, these quarters do
not have one: DEMO is 25 clean fields, DRUG 20, REAC 4, OUTC 3. build_schema
still handles empty and duplicate header names, since the cost is nil and the
format has moved before.
"""
from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

CORRUPT_COL = "_corrupt_record"

# Metadata stamped onto every bronze row. Named with a leading underscore so
# they never collide with a source column and are easy to strip downstream.
META_COLS = [
    "_source_system", "_source_file", "_file_hash",
    "_batch_id", "_load_ts", "_row_hash",
]


def normalise_name(name: str) -> str:
    """lower snake case. FAERS has shipped 'primaryid', 'PRIMARYID' and
    'Primaryid' in different quarters; Part D uses Prscrbr_NPI style. Both
    collapse to the same convention here so downstream code stops caring."""
    out = name.strip().lower()
    for ch in (" ", "-", ".", "/"):
        out = out.replace(ch, "_")
    out = "".join(c for c in out if c.isalnum() or c == "_")
    while "__" in out:
        out = out.replace("__", "_")
    return out.strip("_")


def read_header(path: Path, sep: str, encoding: str = "ISO-8859-1",
                quote: str = "") -> list[str]:
    """Read the header line directly rather than asking Spark.

    ISO-8859-1 rather than utf-8 on purpose: FAERS carries stray high bytes in
    reporter free text, and strict utf-8 throws on them. ISO-8859-1 maps every
    possible byte to a character so it cannot fail, and bronze's job is to land
    bytes, not to adjudicate encoding.

    Spelled ISO-8859-1 rather than latin-1 because this name has to satisfy two
    runtimes: Python accepts both, but the JVM only knows the IANA name and
    Spark fails the read with UnsupportedEncodingException on "latin-1".
    """
    with open(path, "r", encoding=encoding, errors="replace", newline="") as fh:
        line = fh.readline()
    line = line.rstrip("\r\n")
    if quote:
        # Use a real csv parser where the source is genuinely quoted, so a
        # separator inside a quoted header field does not split the column.
        parts = next(csv.reader([line], delimiter=sep, quotechar=quote))
    else:
        parts = line.split(sep)
    return [normalise_name(c) for c in parts]


def build_schema(columns: list[str], sep: str) -> tuple[StructType, list[str]]:
    """All-string schema plus the corrupt-record column.

    Empty header fields are named rather than dropped. If a quarter ever does
    ship a trailing delimiter, dropping the resulting empty column would change
    the field count and turn every single row into a corrupt record - a much
    worse outcome than carrying one junk column.
    """
    seen: dict[str, int] = {}
    fields, names = [], []
    for i, c in enumerate(columns):
        name = c or f"_unnamed_{i}"
        if name in seen:                    # duplicate header names do occur
            seen[name] += 1
            name = f"{name}_{seen[name]}"
        else:
            seen[name] = 0
        names.append(name)
        fields.append(StructField(name, StringType(), True))
    fields.append(StructField(CORRUPT_COL, StringType(), True))
    return StructType(fields), names


def land(
    spark: SparkSession,
    src_path: str | Path,
    source_system: str,
    file_hash: str,
    batch_id: str,
    sep: str = "$",
    encoding: str = "ISO-8859-1",
    quote: str = "",
    escape: str = "",
    multi_line: bool = False,
    has_header: bool = True,
    columns: list[str] | None = None,
) -> tuple[DataFrame, list[str]]:
    """Read one source file into a bronze-shaped DataFrame.

    Returns the frame and the list of business (non-metadata) column names, so
    the caller can hash exactly those and nothing else.

    has_header=False with an explicit `columns` list covers the deleted-cases
    file, which has no usable header at all: its first line is a single space,
    and every subsequent line is a bare case id.
    """
    src_path = Path(src_path)
    if columns is not None:
        header = [normalise_name(c) for c in columns]
    else:
        header = read_header(src_path, sep, encoding, quote)
    schema, names = build_schema(header, sep)

    raw = (
        spark.read
        .option("sep", sep)
        .option("header", has_header)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .option("encoding", encoding)
        # Quoting is per source, and getting it wrong is quietly destructive.
        #
        # FAERS is dollar-delimited with no quoting convention at all, and its
        # free text contains unbalanced double quotes. Leaving Spark's default
        # quote handling on makes the parser treat one stray quote as the start
        # of a quoted field, swallow every following line break, and mangle a
        # whole block of rows into one. So FAERS passes quote="".
        #
        # The CMS csv files are genuinely quoted (prescriber names contain
        # commas), so they pass the normal '"' and need it honoured.
        .option("quote", quote)
        .option("escape", escape)
        .option("multiLine", multi_line)
        .schema(schema)
        .csv(str(src_path))
    )

    return (
        raw
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_file_hash", F.lit(file_hash))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_load_ts", F.current_timestamp())
        # Hash of the business columns only. This catches the same file being
        # loaded twice regardless of any declared business key, which is a
        # different question from "is this case a duplicate" and I want both.
        .withColumn("_row_hash", F.sha2(
            F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("\u0000")) for c in names]),
            256))
    ), names


def corrupt_stats(df: DataFrame) -> dict:
    """Counted, not printed and forgotten. DQ01 reads these numbers, and the
    corrupt rate per quarter is one of the few honest signals that a source
    format has drifted."""
    total = df.count()
    bad = df.filter(F.col(CORRUPT_COL).isNotNull()).count()
    return {
        "rows_total": total,
        "rows_corrupt": bad,
        "corrupt_pct": round(100.0 * bad / total, 6) if total else 0.0,
    }
