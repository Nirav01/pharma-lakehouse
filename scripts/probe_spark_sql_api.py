"""Probe the Spark SQL REST API to see what metrics are actually available.

Usage:
    python scripts/probe_spark_sql_api.py

The benchmark reports bytes scanned from the Spark UI's REST API, and that is
the metric the whole exercise leans on - wall clock on a laptop is confounded by
the OS page cache, bytes scanned is not. So when it came back empty I wanted to
see the raw response rather than guess at the cause.
"""
from __future__ import annotations

import json
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.io import read_delta
from src.common.spark import get_spark, lakehouse_root


def main() -> int:
    spark = get_spark("probe_sql_api", driver_mem="2g")
    path = str(lakehouse_root() / "warehouse" / "bench" / "fact_A")

    read_delta(spark, path).createOrReplaceTempView("probe_t")
    spark.sql("SELECT COUNT(*) FROM probe_t WHERE event_month = '2025-01'").collect()

    ui = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    print(f"uiWebUrl       : {ui}")
    print(f"applicationId  : {app}")
    if not ui:
        print("no Spark UI - set spark.ui.enabled=true")
        spark.stop()
        return 1

    url = f"{ui}/api/v1/applications/{app}/sql?length=1000&offset=0"
    print(f"url            : {url}")
    try:
        with urllib.request.urlopen(url, timeout=15) as resp:
            data = json.loads(resp.read())
    except Exception as exc:  # noqa: BLE001
        print(f"request failed : {type(exc).__name__}: {exc}")
        spark.stop()
        return 1

    print(f"executions     : {len(data)}")
    if not data:
        spark.stop()
        return 1

    print()
    print("all executions, newest first:")
    for e in sorted(data, key=lambda x: -x.get("id", -1)):
        names = {m["name"] for n in e.get("nodes", []) for m in n.get("metrics", [])}
        scan = [x for x in names if "size of files" in x or "number of files" in x]
        print(f"  id={e.get('id'):<3} {str(e.get('description'))[:52]:<52} "
              f"scan_metrics={scan}")

    latest = max(data, key=lambda e: e.get("id", -1))
    print(f"latest id      : {latest.get('id')}")
    print(f"description    : {str(latest.get('description'))[:80]}")
    print(f"top-level keys : {sorted(latest.keys())}")
    print(f"node count     : {len(latest.get('nodes', []))}")

    print("\nall metric names present:")
    names = set()
    for node in latest.get("nodes", []):
        for m in node.get("metrics", []):
            names.add(m["name"])
    for n in sorted(names):
        print(f"    {n}")

    print("\nmetrics that look like scan volume:")
    for node in latest.get("nodes", []):
        for m in node.get("metrics", []):
            if any(k in m["name"].lower() for k in ("size", "files", "bytes", "rows")):
                print(f"    [{node.get('nodeName','?')[:28]:<28}] "
                      f"{m['name']}: {m['value']}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
