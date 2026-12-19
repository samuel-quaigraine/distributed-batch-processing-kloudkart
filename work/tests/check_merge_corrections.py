# suite: no-lake (run by work/run/tests.sh)
"""Integration check of steps.apply_corrections: the real tag, MERGE, writes and time-travel verify.

    spark-submit /home/jovyan/work/tests/check_merge_corrections.py     (exit 0 = pass)

Added after INC-001 (knowledge/incidents.yaml): the crafted-row test classifies in memory and
never ran the MERGE, which failed on the first dev build. Extended 2026-12-16 after the step-4
code review (PHASES.md 4.11): per-line values, the repair path, the state a stop leaves, and two
doctored tables that verify must refuse. This check writes only to the throwaway namespace
lake.kk_test: it drops its tables first, and again at the end on a pass (on a failure they are
kept for inspection).

Order lines written as "step 3" (order_id/line_no, quantity x unit price, discount, promo):
  T1/1 2 x 100.00, 0.00, FS1     T2/1 1 x 50.00, 0.00, FS1     T3/1 1 x 80.00, 0.00, FS1
  T4/1 1 x 30.00, 0.00, NULL     T5/1 1 x 60.00, 5.00, FS1     T6/1 1 x 0.00, 0.00, FREEGIFT
Corrections, tests/data/merge_corrections.csv (file row: expected outcome):
  0 T1/1 40.00 applied   1 X9/1 NO_MATCHING_LINE   2 T2/1 15.00 applied
  3 T2/1 15.00 REPEATED_CORRECTION   4 T4/1 31.00 INVALID_VALUE (above 30.00)
  5 T3/1 20.00 applied   6 T6/1 0.00 NO_CHANGE (discount already 0.00)
Scenarios, each on a fresh "step 3" overwrite:
  1 first run: one MERGE snapshot on the step-3 snapshot; T1, T2, T3 become 40, 15, 20 and only
    discount_ghs changes; +GHS 75.00; corrections_applied records discount_before 0.00
  2 a second call with the old step-3 snapshot id stops (decision 4.2) and commits nothing
  3 repair (step 3 again, then corrections again): replaced, not doubled; tag moved
  4 conflicting file (T1 40.00 and 41.00): stops; tag on the new step-3 snapshot, no
    corrections_applied rows, no corrections rejects (no stale audit trail)
  5 doctored tables: two values swapped (same sum), another column changed, and a reason written
    on a line that was not corrected; verify refuses all three
correction_reason (Phase 5, decision 5.1): after scenario 1 the three corrected lines carry
Finance's reason text for their row (three different texts), the other lines NULL, and the line at
tag before_corrections has none.
Since redesign STEP 1 a rejects write looks up each file's number in {ns}.source_files, which a real
run fills at its start. Setup registers the two CSVs there the same way (fixed 2026-12-18: the check
had failed with TABLE_OR_VIEW_NOT_FOUND since STEP 1, evidence/phase7_merge_corrections_on_head.txt).
"""

import sys
from collections import namedtuple
from decimal import Decimal
from pathlib import Path

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
from common.lake import current_snapshot, ensure_table, new_run_id, replace_all  # noqa: E402
from steps import apply_corrections as ac  # noqa: E402
from steps import source_files  # noqa: E402

NS = "lake.kk_test"
LINES_TABLE = f"{NS}.order_lines"
TABLES = ("order_lines", "corrections_applied", "rejects", "source_files")
CheckedFile = namedtuple("CheckedFile", "path rows source")   # the fields register() reads from the gate
DATA = Path(__file__).resolve().parent / "data"
CSV, CONFLICT_CSV = str(DATA / "merge_corrections.csv"), str(DATA / "merge_corrections_conflict.csv")
DEFAULT = {"customer_id": "C0000001", "product_id": "1", "order_ts": "2026-03-07 14:10:00",
           "order_ts_raw": "2026-03-07 15:10:00", "order_ts_rule": "ORDER_TS_APP_PLUS_1H",
           "channel": "app", "city": "Accra", "status": "delivered",
           "exported_at": "2026-04-02 00:00:00", "schema_version": "2",
           "source_file": "test.parquet", "loaded_run_id": "check_merge_corrections"}
LINES = [("T1", 2, "100.00", "0.00", "FS1"), ("T2", 1, "50.00", "0.00", "FS1"),
         ("T3", 1, "80.00", "0.00", "FS1"), ("T4", 1, "30.00", "0.00", None),
         ("T5", 1, "60.00", "5.00", "FS1"), ("T6", 1, "0.00", "0.00", "FREEGIFT")]
EXPECTED_COUNTS = {"corrections.applied": 3, "corrections.NO_MATCHING_LINE": 1, "corrections.NO_CHANGE": 1,
                   "corrections.REPEATED_CORRECTION": 1, "corrections.INVALID_VALUE": 1}
EXPECTED_AFTER = {"T1": Decimal("40.00"), "T2": Decimal("15.00"), "T3": Decimal("20.00"),
                  "T4": Decimal("0.00"), "T5": Decimal("5.00"), "T6": Decimal("0.00")}
EXPECTED_REASON = {"T1": "promo discount not recorded on app orders",
                   "T2": "voucher applied at the till but not in the export", "T3": "staff discount missed",
                   "T4": None, "T5": None, "T6": None}
EXPECTED_REJECTS = [("INVALID_VALUE", 4, 1), ("NO_CHANGE", 6, 1), ("NO_MATCHING_LINE", 1, 1),
                    ("REPEATED_CORRECTION", 3, 1)]


def drop_test_tables(spark) -> None:
    if NS in (config.namespace(ds) for ds in config.NAMESPACES):
        raise RuntimeError(f"{NS} is a real namespace; this check only writes to a throwaway one")
    for t in TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {NS}.{t} PURGE")


def register_csvs(spark) -> None:
    """Number the two correction CSVs in source_files, as a run's schema gate step does."""
    checked = [CheckedFile(path, sum(1 for _ in open(path, encoding="utf-8")) - 1, ac.SOURCE)
               for path in (CSV, CONFLICT_CSV)]
    source_files.register(spark, NS, checked, "check_merge_corrections")


def write_step3_lines(spark) -> int:
    """Overwrite with the crafted lines, cast to the curated schema; returns the snapshot ('step 3')."""
    table = ensure_table(spark, NS, "order_lines")
    schema = spark.table(table).schema
    rows = [{**DEFAULT, "order_id": o, "line_no": "1", "quantity": str(q), "unit_price_ghs": p,
             "discount_ghs": d, "promo_code": c, "source_row": str(i)}
            for i, (o, q, p, d, c) in enumerate(LINES)]
    text = spark.createDataFrame(rows, ", ".join(f"{f.name} string" for f in schema.fields))
    replace_all(text.select(*[F.col(f.name).cast(f.dataType) for f in schema.fields]), table)
    return current_snapshot(spark, table)


def refs(spark) -> dict:
    return {r.name: r.snapshot_id for r in spark.sql(f"SELECT name, snapshot_id FROM {LINES_TABLE}.refs").collect()}


def corrections_rejects(spark) -> list:
    return sorted(tuple(r) for r in spark.table(f"{NS}.rejects").where(F.col("source") == ac.SOURCE)
                  .groupBy("reason_code", "source_row").count().collect())


def check_applied(spark, summary: dict, step3: int) -> list[str]:
    """Scenario 1 and 3: the state after a successful corrections run on step-3 snapshot step3."""
    fails = [f"{k}: expected {v}, got {summary.get(k)}" for k, v in EXPECTED_COUNTS.items() if summary.get(k) != v]
    v = summary["verify"]
    want = {"lines_changed": 3, "other_columns_changed": 0, "rows_only_one_side": 0, "per_line_mismatches": 0,
            "duplicate_keys": 0, "discount_added": "75.00", "promo_lines_zero_discount_after": 0,
            "reason_mismatches": 0}
    fails += [f"verify.{k}: expected {w}, got {v.get(k)}" for k, w in want.items() if v.get(k) != w]
    r = refs(spark)
    parent = spark.sql(f"SELECT parent_id FROM {LINES_TABLE}.snapshots WHERE snapshot_id = {r['main']}").first()[0]
    if r.get(ac.TAG) != step3 or parent != step3 or r["main"] == step3:
        fails.append(f"expected main = one MERGE on tagged step-3 snapshot {step3}, got refs {r}, parent {parent}")
    after = {row.order_id: row.discount_ghs for row in spark.table(LINES_TABLE).collect()}
    if after != EXPECTED_AFTER:
        fails.append(f"discount_ghs after: {after}")
    reasons = {row.order_id: row.correction_reason for row in spark.table(LINES_TABLE).collect()}
    if reasons != EXPECTED_REASON:
        fails.append(f"correction_reason after: {reasons}")
    applied = {row.order_id: row for row in spark.table(f"{NS}.corrections_applied").collect()}
    for key, row in applied.items():
        if (row.discount_before_ghs, row.discount_after_ghs, row.before_snapshot_id, row.after_snapshot_id) \
                != (Decimal("0.00"), EXPECTED_AFTER[key], step3, r["main"]):
            fails.append(f"corrections_applied row {key}: {row.asDict()}")
    if sorted(applied) != ["T1", "T2", "T3"]:
        fails.append(f"corrections_applied keys {sorted(applied)}")
    if corrections_rejects(spark) != EXPECTED_REJECTS:
        fails.append(f"rejects (reason, file row, count): {corrections_rejects(spark)}")
    old = spark.sql(f"SELECT discount_ghs, correction_reason FROM {LINES_TABLE} VERSION AS OF '{ac.TAG}' "
                    f"WHERE order_id = 'T1'").first()
    if (old.discount_ghs, old.correction_reason) != (Decimal("0.00"), None):
        fails.append(f"T1 at tag {ac.TAG} should be 0.00 with no reason, is {tuple(old)}")
    if (summary["before"]["discount_ghs"], summary["after"]["discount_ghs"]) != ("5.00", "80.00"):
        fails.append(f"totals before/after: {summary['before']} / {summary['after']}")
    return fails


def expect_stop(spark, csv: str, step3: int, label: str) -> list[str]:
    before = current_snapshot(spark, LINES_TABLE)
    try:
        ac.apply_corrections(spark, csv, NS, new_run_id(), step3)
        return [f"{label}: did not stop"]
    except ac.CorrectionsStopError as exc:
        print(f"STOP {label}: {str(exc)[:120]}")
    return [] if current_snapshot(spark, LINES_TABLE) == before else [f"{label}: committed an order_lines snapshot"]


def check_stop_leaves_truth(spark) -> list[str]:
    """Scenario 4: after a stop, the audit trail describes the uncorrected table, not the previous run."""
    step3 = write_step3_lines(spark)
    fails = expect_stop(spark, CONFLICT_CSV, step3, "conflicting values")
    r, applied = refs(spark), spark.table(f"{NS}.corrections_applied").count()
    if r.get(ac.TAG) != step3 or r["main"] != step3 or applied != 0 or corrections_rejects(spark):
        fails.append(f"stale audit after stop: refs {r} (step 3 {step3}), corrections_applied rows {applied}, "
                     f"corrections rejects {corrections_rejects(spark)}")
    return fails


def doctor_and_expect_refusal(spark, step3: int, set_sql: str, expected: str) -> list[str]:
    """Scenario 5: commit a doctored snapshot; verify against it must raise naming the expected check."""
    spark.sql(f"UPDATE {LINES_TABLE} SET {set_sql} WHERE order_id IN ('T1', 'T2', 'T4')")
    try:
        ac.verify(spark, NS, step3, current_snapshot(spark, LINES_TABLE))
        return [f"verify accepted a doctored table ({expected})"]
    except ac.CorrectionsStopError as exc:
        print(f"REFUSED {expected}: {str(exc)[:100]}")
        return [] if expected in str(exc) else [f"verify refused, but not for {expected}: {exc}"]


def scenarios(spark) -> list[str]:
    step3 = write_step3_lines(spark)
    summary = ac.apply_corrections(spark, CSV, NS, new_run_id(), step3)
    print("SUMMARY", summary)
    fails = check_applied(spark, summary, step3)
    fails += expect_stop(spark, CSV, step3, "second call with the old step-3 snapshot (4.2)")
    step3 = write_step3_lines(spark)
    fails += check_applied(spark, ac.apply_corrections(spark, CSV, NS, new_run_id(), step3), step3)
    fails += check_stop_leaves_truth(spark)
    step3 = write_step3_lines(spark)
    ac.apply_corrections(spark, CSV, NS, new_run_id(), step3)
    swap = ("discount_ghs = CASE order_id WHEN 'T1' THEN CAST(15.00 AS DECIMAL(12,2)) "
            "WHEN 'T2' THEN CAST(40.00 AS DECIMAL(12,2)) ELSE discount_ghs END")
    fails += doctor_and_expect_refusal(spark, step3, swap, "per_line_mismatches")
    unswap = ("discount_ghs = CASE order_id WHEN 'T1' THEN CAST(40.00 AS DECIMAL(12,2)) "
              "WHEN 'T2' THEN CAST(15.00 AS DECIMAL(12,2)) ELSE discount_ghs END, "
              "city = CASE order_id WHEN 'T4' THEN 'Kumasi' ELSE city END")
    fails += doctor_and_expect_refusal(spark, step3, unswap, "other_columns_changed")
    reason_on_t4 = ("city = CASE order_id WHEN 'T4' THEN 'Accra' ELSE city END, "
                    "correction_reason = CASE order_id WHEN 'T4' THEN 'not corrected' ELSE correction_reason END")
    fails += doctor_and_expect_refusal(spark, step3, reason_on_t4, "reason_mismatches")
    return fails


def main() -> int:
    spark = config.spark_session("check_merge_corrections")
    fails: list[str] = []
    try:
        drop_test_tables(spark)
        register_csvs(spark)
        fails = scenarios(spark)
        if not fails:
            drop_test_tables(spark)
    except Exception as exc:                       # report any failure as a test failure, tables kept
        fails.append(f"{type(exc).__name__}: {str(exc)[:600]}")
    finally:
        spark.stop()
    for f in fails:
        print("FAIL", f)
    print("PASS" if not fails else f"{len(fails)} FAILURES (tables kept in {NS} for inspection)")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
