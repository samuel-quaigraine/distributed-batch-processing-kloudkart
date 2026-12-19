# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""The single-machine competitor gives Spark's promotion table exactly (PHASES.md item 4d, decision 4.d1).

    spark-submit /home/jovyan/work/tests/check_duckdb_equals_spark.py --dataset dev \
        --csv /home/jovyan/work/reports/promo_duckdb_dev.csv          (exit 0 = pass; read only)

Written before baseline_duckdb.py. A timing of the competitor counts only for a dataset where this
check passes: otherwise the two engines did different work.
Compares lake.<ns>.promo_performance (current snapshot) with the CSV that baseline_duckdb.py wrote:
  * the same promo_code set, one row each;
  * every column of the table except the lineage columns (events_snapshot_id,
    order_lines_snapshot_id, loaded_run_id), compared exactly: text and timestamps as text, counts
    as integers, money and decimals as Decimal at the table's scale; an empty CSV cell equals NULL.
Edge cases: a missing CSV, a missing column on either side, or a duplicate promo_code fails.
"""

import argparse
import csv
import sys
from decimal import Decimal
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402

LINEAGE = {"events_snapshot_id", "order_lines_snapshot_id", "loaded_run_id"}


def norm(value, kind: str):
    """Spark value or CSV text -> a comparable value; NULL / empty -> None."""
    if value is None or value == "":
        return None
    if kind == "timestamp":
        return str(value)[:19].replace("T", " ")
    if kind in ("bigint", "int"):
        return int(value)
    if kind.startswith("decimal"):
        scale = int(kind.split(",")[1].rstrip(")"))
        return Decimal(str(value)).quantize(Decimal(1).scaleb(-scale))
    return str(value)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--csv", required=True, type=Path)
    args = ap.parse_args()
    spark = config.spark_session("check_duckdb_equals_spark")
    try:
        table = spark.table(f"{config.namespace(args.dataset)}.promo_performance")
        kinds = {f.name: f.dataType.simpleString() for f in table.schema.fields if f.name not in LINEAGE}
        spark_rows = {r["promo_code"]: r.asDict() for r in table.collect()}
    finally:
        spark.stop()
    if not args.csv.exists():
        print(f"FAIL {args.csv} does not exist")
        return 1
    with args.csv.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = sorted(set(kinds) - set(reader.fieldnames or []))
        rows = list(reader)
    problems = [f"columns missing from the CSV: {missing}"] if missing else []
    codes = [r["promo_code"] for r in rows]
    if len(codes) != len(set(codes)):
        problems.append("duplicate promo_code in the CSV")
    if set(codes) != set(spark_rows):
        problems.append(f"promo codes differ: only Spark {sorted(set(spark_rows) - set(codes))[:5]}, "
                        f"only CSV {sorted(set(codes) - set(spark_rows))[:5]}")
    equal = 0
    for row in rows:
        want = spark_rows.get(row["promo_code"])
        if want is None:
            continue
        diffs = [f"{c}: spark {norm(want[c], k)} csv {norm(row.get(c), k)}"
                 for c, k in kinds.items() if c in row and norm(want[c], k) != norm(row[c], k)]
        if diffs:
            problems.append(f"{row['promo_code']}: {diffs[:4]}")
        else:
            equal += 1
    print(f"promotions equal in every column: {equal} of {len(spark_rows)} ({len(kinds)} columns)")
    for p in problems[:20]:
        print(f"FAIL {p}")
    print("PASS" if not problems else f"FAIL {len(problems)} problem(s)")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
