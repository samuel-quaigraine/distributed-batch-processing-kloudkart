"""replicate_history.py: build a larger raw copy by replicating a generated copy with shifted IDs.

    spark-submit /home/jovyan/work/jobs/tools/replicate_history.py --src history \
        --dst /home/jovyan/data/scale_3.0x --copies 3 [--dry-run]

Why (PHASES.md item 4, choice 1): the generator stops at --scale 2.0, and its copies share one
cohort, so their order IDs are the same sequence and cannot be combined. The 3x point is the history
three times over: copy 0 is every source file as it is (same bytes); copies 1..n-1 are the same rows
with event_id, session_id and order_id shifted to prefix + (number + copy * OFFSET). Same days, same
products, same customers, three times the events and orders per day.

What it keeps, so the pipeline sees exports of the same shape (checked by
work/tests/check_replicate_history.py):
  * folders and file names (copy r of part-00000.parquet is part-00000-x<r>.parquet, same folder)
  * each file's Arrow schema with its metadata (dictionary partition columns, time zones), and its
    compression; the schema gate compares exactly these (schema_gate.check_parquet)
  * the link between purchase events and order lines (both shifted by the same copy number), and
    between corrections and order lines (corrections are copied per copy too); Finance's 5
    unmatched corrections stay unmatched in every copy
  * products and promotions once
What it does not reproduce: new customers (copies reuse customer_id), or anything the generator
would vary with volume other than row counts.

Why pyarrow, not Spark: Spark would rewrite the column types the gate checks (dictionary columns,
timestamp zones). This is a test-data tool, not the pipeline; it uses vectorised Arrow compute only.

Safety: the source is only read. The output is written to <dst>.partial and renamed to <dst> at the
end, so a failed run leaves no half copy under the final name. A destination that exists and is not
empty, or that lies inside the source (or the reverse), is refused before anything is written.
--dry-run reads every file and validates every ID (format, range), and writes nothing.
Edge cases: an ID that is not prefix+digits, a number with a leading zero (shifting could collide
'S7' with 'S007'), or a number >= OFFSET stops the run; NULL IDs stay NULL; hidden paths ('.', '_')
are skipped, as the gate skips them; any other unknown file stops the run.
"""

import argparse
import os
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config  # noqa: E402
from common.logs import get_logger, step  # noqa: E402

log = get_logger("replicate_history")
OFFSET = 1_000_000_000                     # above every ID number in the history (max ~6.8e7)
ID_COLUMNS = frozenset({"event_id", "session_id", "order_id"})
ID_PATTERN = r"^(?P<prefix>\D+)(?P<num>[1-9]\d*|0)$"
CORRECTIONS = Path("corrections/finance_corrections.csv")
COPIED_AS_IS = {Path("reference/products.parquet"), Path("reference/promotions.csv")}
PROGRESS_EVERY = 1_000


class ReplicateError(RuntimeError):
    """The copy cannot be made safely; nothing under the final destination name was written."""


def hidden(rel: Path) -> bool:
    return any(part.startswith((".", "_")) for part in rel.parts)


def copy_name(rel: Path, r: int) -> Path:
    return rel.with_name(f"{rel.stem}-x{r}{rel.suffix}")


def shift_ids(values, r: int):
    """prefix + (number + r * OFFSET) for every non-NULL value; same array kind and type back."""
    chunked = isinstance(values, pa.ChunkedArray)
    arr = values.combine_chunks() if chunked else values
    parts = pc.extract_regex(arr, ID_PATTERN)
    unmatched = pc.sum(pc.and_(pc.is_null(parts), pc.is_valid(arr))).as_py() or 0
    if unmatched:
        sample = pc.filter(arr, pc.and_(pc.is_null(parts), pc.is_valid(arr)))[:3].to_pylist()
        raise ReplicateError(f"{unmatched} ID(s) are not prefix+digits without a leading zero: {sample}")
    num = pc.cast(pc.struct_field(parts, [1]), pa.int64())
    top = pc.max(num).as_py()
    if top is not None and top >= OFFSET:
        raise ReplicateError(f"ID number {top} >= OFFSET {OFFSET}: shifted copies could collide")
    shifted = pc.add(num, pa.scalar(r * OFFSET, pa.int64()))
    out = pc.binary_join_element_wise(pc.struct_field(parts, [0]), pc.cast(shifted, pa.string()), "")
    out = out.cast(arr.type)
    return pa.chunked_array([out]) if chunked else out


def check_destination(src: Path, dst: Path) -> None:
    s, d = src.resolve(), dst.resolve()
    if d == s or s in d.parents or d in s.parents:
        raise ReplicateError(f"destination {dst} and source {src} overlap")
    for target in (dst, Path(f"{dst}.partial")):
        if target.exists() and any(target.iterdir()):
            raise ReplicateError(f"{target} exists and is not empty; choose a new folder")


def replicate_parquet(src: Path, out: Path, rel: Path, copies: int, dry_run: bool) -> int:
    """Copy 0 as is, copies 1..n-1 with shifted IDs; returns the source file's rows."""
    # partitioning=None: read the file alone. With the default (hive), pyarrow adds the folder's
    # ingest_date / year / month / export_date as a column the file does not hold, and the copy would
    # carry it (the gate rejected 18,446 dev copies for this, evidence/phase4_replicate_tests_after.txt).
    table = pq.read_table(src / rel, partitioning=None)
    codec = pq.read_metadata(src / rel).row_group(0).column(0).compression.lower()
    shifted = {r: {n: shift_ids(table[n], r) for n in table.column_names if n in ID_COLUMNS}
               for r in range(1, copies)}
    if not dry_run:
        (out / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src / rel, out / rel)
        for r, cols in shifted.items():
            copy = table
            for name, col in cols.items():
                copy = copy.set_column(copy.column_names.index(name), copy.schema.field(name), col)
            pq.write_table(copy, out / copy_name(rel, r), compression=codec)
    return table.num_rows


def replicate_corrections(src: Path, out: Path, copies: int, dry_run: bool) -> int:
    raw = (src / CORRECTIONS).read_bytes().decode("utf-8")
    newline = "\r\n" if "\r\n" in raw else "\n"
    lines = raw.splitlines()
    header, body = lines[0], [ln for ln in lines[1:] if ln.strip()]
    ids = pa.array([ln.split(",", 1)[0] for ln in body])
    rows = list(body)
    for r in range(1, copies):
        rows += [f"{i},{ln.split(',', 1)[1]}" for i, ln in zip(shift_ids(ids, r).to_pylist(), body)]
    if not dry_run:
        (out / CORRECTIONS).parent.mkdir(parents=True, exist_ok=True)
        (out / CORRECTIONS).write_bytes(newline.join([header, *rows, ""]).encode("utf-8"))
    return len(body)


def source_files(src: Path) -> list[Path]:
    files = sorted(p.relative_to(src) for p in src.rglob("*") if p.is_file())
    return [rel for rel in files if not hidden(rel)]


def replicate(src: Path, dst: Path, copies: int, dry_run: bool = False) -> dict:
    """Write the replicated copy to dst (or only validate, with dry_run); returns rows per folder."""
    if copies < 2:
        raise ReplicateError("copies must be at least 2")
    check_destination(src, dst)
    out = Path(f"{dst}.partial")
    rows: dict[str, int] = {}
    files = source_files(src)
    for i, rel in enumerate(files, 1):
        folder = rel.parts[0]
        if rel in COPIED_AS_IS:
            if not dry_run:
                (out / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src / rel, out / rel)
            continue
        if rel == CORRECTIONS:
            n = replicate_corrections(src, out, copies, dry_run)
        elif rel.suffix == ".parquet" and folder in ("clickstream", "orders"):
            n = replicate_parquet(src, out, rel, copies, dry_run)
        else:
            raise ReplicateError(f"unknown file {rel}: no rule to replicate it")
        rows[folder] = rows.get(folder, 0) + n
        if i % PROGRESS_EVERY == 0:
            log.info("%d of %d files", i, len(files))
    if not dry_run:
        if dst.exists():
            dst.rmdir()                     # empty, checked above
        os.replace(out, dst)
    return {"files": len(files), "source_rows": rows,
            "written_rows": {k: v * copies for k, v in rows.items()}, "dry_run": dry_run}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--src", required=True, help="generated copy to replicate, e.g. history (read only)")
    ap.add_argument("--dst", required=True, type=Path, help="new folder, e.g. /home/jovyan/data/scale_3.0x")
    ap.add_argument("--copies", type=int, default=3)
    ap.add_argument("--dry-run", action="store_true", help="read and validate everything, write nothing")
    args = ap.parse_args()
    src = config.dataset_dir(args.src)
    with step(log, f"replicate {src} x{args.copies} -> {args.dst}") as s:
        summary = replicate(src, args.dst, args.copies, args.dry_run)
        s.update(files=summary["files"], dry_run=args.dry_run,
                 **{f"{k}.source": v for k, v in summary["source_rows"].items()},
                 **{f"{k}.written": v for k, v in summary["written_rows"].items()})
    return 0


if __name__ == "__main__":
    sys.exit(main())
