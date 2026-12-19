"""Capture the golden fingerprints of one dataset's curated tables (read only; STEP 0 of the redesign).

    spark-submit /home/jovyan/work/tests/golden_snapshot.py --dataset dev
    spark-submit /home/jovyan/work/tests/golden_snapshot.py --dataset history

Writes work/reports/golden/<dataset>.json (fingerprints, snapshot ids, schemas) and
work/reports/golden/<dataset>_promo_performance.json (every row). Refuses to overwrite an existing
golden file: the golden is taken once, from the tables built by the code at tag pre-redesign.
Copy both to evidence/golden/ with `bash work/run/golden_to_evidence.sh <dataset>` on the host (evidence/ is
not mounted in the container); that script refuses to overwrite an existing golden.
"""

import argparse
import json
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from golden_fingerprints import fingerprints, promo_rows  # noqa: E402

GOLDEN_DIR = config.REPORT_DIR / "golden"
TABLES = ("events", "order_lines", "rejects", "corrections_applied", "promo_performance",
          "promo_windows", "promotions", "products")



def main_snapshot(spark, ns: str, table: str) -> int:
    """The snapshot id the table's `main` branch points at."""
    return spark.sql(f"SELECT snapshot_id FROM {ns}.{table}.refs WHERE name = 'main'").first()[0]

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ds = ap.parse_args().dataset
    out, promo = GOLDEN_DIR / f"{ds}.json", GOLDEN_DIR / f"{ds}_promo_performance.json"
    if out.exists() or promo.exists():
        print(f"REFUSED: {out.name} or {promo.name} exists; the golden is taken once")
        return 1
    spark = config.spark_session(f"golden_snapshot_{ds}")
    ns = config.namespace(ds)
    data = {"dataset": ds, "namespace": ns,
            "snapshots": {t: main_snapshot(spark, ns, t) for t in TABLES},
            "schemas": {t: [f"{f.name}:{f.dataType.simpleString()}" for f in spark.table(f"{ns}.{t}").schema.fields]
                        for t in TABLES},
            "fingerprints": fingerprints(spark, ns)}
    rows = promo_rows(spark, ns)
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(data, indent=1, sort_keys=True), encoding="utf-8")
    promo.write_text(json.dumps(rows, indent=1), encoding="utf-8")
    for table, groups in data["fingerprints"].items():
        print(f"GOLDEN {ds} {table}: {len(groups)} groups, {sum(g['n'] for g in groups.values()):,} rows")
    print(f"GOLDEN {ds} promo_performance: {len(rows)} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
