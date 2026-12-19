# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Read-only check of a replicated copy against its source (PHASES.md item 4c).

    spark-submit /home/jovyan/work/tests/check_scale_copy.py --src history --dst scale_3.0x [--sample 40]
    (exit 0 = pass; no Spark job runs; nothing is written)

The tool itself is tested on dev by check_replicate_history.py, every file and value. This check
confirms the real copy, which is too large to compare in full in reasonable time:
  1 the schema gate passes on the copy
  2 rows per source: copy = copies x source (events_old, events_new, order_lines, corrections);
    products and promotions 1x; file count = copies x source data files + the 3 single files
  3 a random sample of source Parquet files (fixed seed, so reruns check the same files): copy 0 has
    the source's bytes; each copy r has the source's schema and rows, IDs = shift_ids(source, r),
    every other column equal
"""

import argparse
import random
import sys

import pyarrow.parquet as pq

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
import schema_gate  # noqa: E402
from tools import replicate_history as rh  # noqa: E402

SEED = 20261216
FAILURES: list[str] = []


def check(ok: bool, what: str) -> None:
    print(("OK   " if ok else "FAIL ") + what)
    if not ok:
        FAILURES.append(what)


def rows_by_source(checked) -> dict:
    out: dict = {}
    for c in checked:
        out[c.source] = out.get(c.source, 0) + c.rows
    return out


def check_sample(src, dst, copies: int, n: int) -> None:
    files = sorted(p.relative_to(src) for p in src.rglob("*.parquet")
                   if not rh.hidden(p.relative_to(src)) and p.relative_to(src).parts[0] != "reference")
    rng = random.Random()
    rng.seed(SEED)                                 # fixed seed: reruns check the same files
    sample = rng.sample(files, min(n, len(files)))
    bad = []
    for rel in sample:
        if (src / rel).read_bytes() != (dst / rel).read_bytes():
            bad.append(f"{rel}: copy 0 bytes differ")
        source = pq.read_table(src / rel, partitioning=None)
        for r in range(1, copies):
            copy = pq.read_table(dst / rh.copy_name(rel, r), partitioning=None)
            if copy.schema != source.schema:
                bad.append(f"{rel} x{r}: schema differs")
            for name in source.column_names:
                want = rh.shift_ids(source[name], r) if name in rh.ID_COLUMNS else source[name]
                if not copy[name].equals(want):
                    bad.append(f"{rel} x{r}: {name} differs")
    check(not bad, f"3 sample of {len(sample)} source files (seed {SEED}), {copies} copies each: {bad[:5]}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--src", required=True)
    ap.add_argument("--dst", required=True)
    ap.add_argument("--copies", type=int, default=3)
    ap.add_argument("--sample", type=int, default=40)
    args = ap.parse_args()
    src, dst = config.dataset_dir(args.src), config.dataset_dir(args.dst)
    src_checked, _ = schema_gate.run_gate(src)
    dst_checked, dst_skipped = schema_gate.run_gate(dst)
    check(True, f"1 schema gate passes on {dst} ({len(dst_checked)} files, hidden skipped {len(dst_skipped)})")
    src_rows, dst_rows = rows_by_source(src_checked), rows_by_source(dst_checked)
    for source, n in sorted(src_rows.items()):
        factor = 1 if source in ("products", "promotions") else args.copies
        check(dst_rows.get(source) == n * factor, f"2 {source}: {dst_rows.get(source):,} = {factor} x {n:,}")
    singles = sum(1 for c in src_checked if c.source in ("products", "promotions", "corrections"))
    want_files = (len(src_checked) - singles) * args.copies + singles
    check(len(dst_checked) == want_files, f"2 files: {len(dst_checked):,} = {args.copies} x "
                                          f"{len(src_checked) - singles:,} + {singles}")
    check_sample(src, dst, args.copies, args.sample)
    print(f"FAIL {len(FAILURES)} check(s)" if FAILURES else "PASS")
    return 1 if FAILURES else 0


if __name__ == "__main__":
    sys.exit(main())
