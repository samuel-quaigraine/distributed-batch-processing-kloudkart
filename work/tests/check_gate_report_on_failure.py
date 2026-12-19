# suite: no-lake (run by work/run/tests.sh)
"""A failed schema gate leaves a report file naming every problem (drill 2 follow-up). No lake access.

    spark-submit /home/jovyan/work/tests/check_gate_report_on_failure.py     (exit 0 = pass)

Why: in drill 2 the gate stopped the run correctly, but wrote no report, so the runbook's first step
had only the console and the log to read (postmortems/2026-12-18-drill2-changed-column.md, actions).
Everything is written under a temporary folder: crafted exports, and the report folder
(config.REPORT_DIR is pointed there), so the real work/reports files are never touched.

Cases (expected outcome written before running):
  g1  one order export with discount_ghs renamed discount_amount_ghs -> SchemaGateError; the file
      schema_gate_t_failed.json exists with status FAILED, the run id, one problem naming the file,
      discount_ghs as missing and discount_amount_ghs as unexpected; schema_gate_t.json is NOT written
      (the last good report stays). Before the fix: no failed report -> FAIL.
  g2  the same folder with the file fixed -> gate passes; schema_gate_t.json written with 1 checked file.
  g3  a month run that fails writes schema_gate_t_2025-08_failed.json, not the full run's name.
"""

import json
import shutil
import sys
import tempfile
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import build_history  # noqa: E402
import config  # noqa: E402
import schemas  # noqa: E402
from schema_gate import SchemaGateError  # noqa: E402

EXPORT = "orders/export_date=2025-08-02"
RENAMED = ("discount_ghs", "discount_amount_ghs")


def write_export(spark, root: Path, rename: bool) -> None:
    """One empty order export with the V2 schema, the discount column renamed if asked (Spark writes the footer)."""
    folder = root / EXPORT
    shutil.rmtree(folder, ignore_errors=True)
    frame = spark.createDataFrame([], schemas.ORDERS_V2)
    if rename:
        frame = frame.withColumnRenamed(*RENAMED)
    frame.coalesce(1).write.parquet(str(folder))   # _SUCCESS and .crc files are hidden: the gate skips them


def run_gate(root: Path, month: str | None = None) -> Exception | None:
    """Run the build's gate step; return the error it raised, or None."""
    try:
        build_history.gate(root, "t", "test-run-1", month)
    except SchemaGateError as err:
        return err
    return None


def main() -> int:
    spark = config.spark_session("check_gate_report_on_failure")
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        root, reports = Path(tmp) / "data", Path(tmp) / "reports"
        config.REPORT_DIR = reports

        write_export(spark, root, rename=True)
        err = run_gate(root)
        failed = reports / "schema_gate_t_failed.json"
        if err is None:
            failures.append("g1: the gate passed a renamed column")
        elif not failed.is_file():
            failures.append("g1: no failed report written")
        else:
            rep = json.loads(failed.read_text())
            problems = rep.get("problems", [])
            if rep.get("status") != "FAILED" or rep.get("run_id") != "test-run-1":
                failures.append(f"g1: status/run_id wrong: {rep.get('status')}, {rep.get('run_id')}")
            if len(problems) != 1 or EXPORT not in problems[0] or "discount_ghs" not in problems[0] \
                    or "discount_amount_ghs" not in problems[0]:
                failures.append(f"g1: problems do not name the file and both columns: {problems}")
        if (reports / "schema_gate_t.json").exists():
            failures.append("g1: the passing report name was written by a failed gate")

        write_export(spark, root, rename=False)
        if run_gate(root) is not None:
            failures.append("g2: the gate failed a correct file")
        else:
            ok = json.loads((reports / "schema_gate_t.json").read_text())
            if len(ok.get("checked", [])) != 1:
                failures.append(f"g2: checked files {len(ok.get('checked', []))}, expected 1")

        write_export(spark, root, rename=True)
        run_gate(root, month="2025-08")
        if not (reports / "schema_gate_t_2025-08_failed.json").is_file():
            failures.append("g3: a failed month gate wrote no month report")
    spark.stop()
    for f in failures:
        print("FAIL", f)
    print("PASS" if not failures else f"FAILED {len(failures)} check(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
