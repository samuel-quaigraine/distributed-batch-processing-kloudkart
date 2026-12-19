# suite: no-lake (run by work/run/tests.sh)
"""Per-file fingerprints find every file whose landed rows differ from its raw rows (redesign STEP 4).

No lake access. Usage (exit 0 = pass):

    spark-submit /home/jovyan/work/tests/check_file_fingerprints.py

A raw file of n rows has row positions 0..n-1 (probe P2), so its fingerprint is known from the footer
count alone: n rows, position sum n(n-1)/2, sum of squares (n-1)n(2n-1)/6, min 0, max n-1. The landed
side (curated rows plus rejects) must give exactly that per file.

Cases (crafted rows; expected outcomes written before the code):
  good          rows split between curated and rejects, an empty file with nothing landed: nothing flagged
  missing       one row never landed: flagged
  doubled       one row landed twice: flagged
  moved         one row missing and another doubled (count unchanged): flagged
  pair          two rows replaced by two others with the same sum (count and sum unchanged): flagged
  out of range  a position past the end of the file: flagged
  unknown file  a landed row whose file is not a raw file of this run: flagged
  month counts  curated rows per (source, month) come from the same aggregate
  formula       the closed forms equal a brute-force sum for n = 0..60
Known limit (documented, asserted so it stays visible): three coordinated errors can keep count, sum
and sum of squares equal ({1,5,6} replaced by {2,3,7}). The exact row-id join (--deep-reconcile, and
always for a file that does not balance) is the check for that case.
"""

import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from steps import file_fingerprints as fp  # noqa: E402

ROWS = "source string, data_month string, file_id int, row_index bigint"
RAW_ROWS = {1: 5, 2: 4, 3: 0, 8: 8}   # file_id -> footer row count; file 3 is empty


def landed(spark, curated: list[tuple], rejected: list[tuple]) -> dict:
    parts = fp.parts(spark.createDataFrame(curated, ROWS)) + fp.parts(spark.createDataFrame(rejected, ROWS))
    return fp.by_file(parts)


def rows(file_id: int, positions: list[int], month: str = "2026-02") -> list[tuple]:
    return [("events_new", month, file_id, p) for p in positions]


def main() -> int:
    spark = config.spark_session("check_file_fingerprints")
    try:
        for n in range(61):
            want = (n, sum(range(n)), sum(i * i for i in range(n)), 0 if n else None, n - 1 if n else None)
            assert fp.expected({7: n})[7] == want, f"formula n={n}: {fp.expected({7: n})[7]} != {want}"
        expected = fp.expected(RAW_ROWS)
        base = rows(2, [0, 1, 2, 3]) + rows(8, list(range(8)))
        cases = {
            "good": (rows(1, [0, 1, 2]) + base, rows(1, [3, 4]), []),
            "missing": (rows(1, [0, 1, 3]) + base, rows(1, [4]), [1]),
            "doubled": (rows(1, [0, 1, 2, 2]) + base, rows(1, [3, 4]), [1]),
            "moved": (rows(1, [0, 1, 3, 3]) + base, rows(1, [4]), [1]),
            "pair": (rows(1, [0, 1, 2]) + rows(2, [1, 1, 2, 2]) + rows(8, list(range(8))), rows(1, [3, 4]), [2]),
            "out of range": (rows(1, [0, 1, 2]) + rows(2, [0, 1, 2, 4]) + rows(8, list(range(8))),
                             rows(1, [3, 4]), [2]),
            "unknown file": (rows(1, [0, 1, 2]) + base + rows(9, [0]), rows(1, [3, 4]), [9]),
        }
        for name, (curated, rejected, want) in cases.items():
            got = fp.unbalanced(expected, landed(spark, curated, rejected))
            assert got == want, f"case {name}: expected {want}, got {got}"
        # positions 0..7 of file 8 with {1,5,6} replaced by {2,3,7}: count 8, sum 28, squares 140, min 0, max 7
        swapped = [0, 2, 3, 4, 7] + [2, 3, 7]
        assert (len(swapped), sum(swapped), sum(i * i for i in swapped)) == (8, 28, 140)
        coordinated = rows(1, [0, 1, 2, 3, 4]) + rows(2, [0, 1, 2, 3]) + rows(8, swapped)
        assert fp.unbalanced(expected, landed(spark, coordinated, [])) == [], "known limit no longer applies"
        month_rows = rows(1, [0, 1], "2026-01") + rows(1, [2, 3, 4], "2026-02") + rows(2, [0, 1, 2, 3], "2026-02")
        counts = fp.month_counts(fp.parts(spark.createDataFrame(month_rows, ROWS)))
        assert counts == {("events_new", "2026-01"): 2, ("events_new", "2026-02"): 7}, counts
        print(f"PASS check_file_fingerprints: {len(cases)} cases, closed forms for n = 0..60, month counts; "
              "known limit (three coordinated errors) documented")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
