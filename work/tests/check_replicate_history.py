# suite: no-lake (run by work/run/tests.sh)
"""Check of tools/replicate_history.py (PHASES.md item 4b), written before the tool.

    spark-submit /home/jovyan/work/tests/check_replicate_history.py      (exit 0 = pass; no Spark job runs)

Source: the dev copy, read only. Output: a temporary folder in the container's /tmp, deleted on a
pass (kept on a failure, its path printed). Nothing is written to the data volume or the lake.

Checks:
  1 shift_ids on crafted values: prefix kept, number + copy * OFFSET, NULL kept; a value that is not
    prefix+digits, a number with a leading zero, or a number >= OFFSET stops loudly
  2 a non-empty destination, or a destination inside the source, is refused before anything is written
  3 the schema gate passes on the copy, and rows per source are exactly 3x the source's
    (events_old, events_new, order_lines, corrections); products and promotions 1x
  4 per Parquet file: copy 0 has the source's bytes; copies 1..n have the source's Arrow schema
    (metadata included), compression and rows; event_id / session_id / order_id equal
    shift_ids(source, r); every other column equal
  5 corrections: copy r's order_id = shift of the source's; other fields equal; header once
  6 hidden paths (.ipynb_checkpoints) are not copied
  7 shifted ids never meet the source's ids (old and new events, orders)
"""

import shutil
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
import schema_gate  # noqa: E402
from tools import replicate_history as rh  # noqa: E402

COPIES = 3
FAILURES: list[str] = []


def check(ok: bool, what: str) -> None:
    print(("OK   " if ok else "FAIL ") + what)
    if not ok:
        FAILURES.append(what)


def raises(fn, exc) -> bool:
    try:
        fn()
    except exc:
        return True
    return False


def check_shift() -> None:
    got = rh.shift_ids(pa.array(["E71102", "ev47560136", "KK-1000000", "s-10424882", None]), 2).to_pylist()
    want = ["E2000071102", "ev2047560136", "KK-2001000000", "s-2010424882", None]
    check(got == want, f"1 shift_ids crafted values: {got}")
    for bad in (["E7x"], ["E007"], ["E" + str(rh.OFFSET)], ["12345"]):
        check(raises(lambda b=bad: rh.shift_ids(pa.array(b), 1), rh.ReplicateError), f"1 shift_ids refuses {bad}")


def check_refusals(src: Path, tmp: Path) -> None:
    busy = tmp / "busy"
    busy.mkdir()
    (busy / "x").write_text("x")
    check(raises(lambda: rh.replicate(src, busy, COPIES), rh.ReplicateError), "2 non-empty destination refused")
    check(raises(lambda: rh.replicate(src, src / "inside", COPIES), rh.ReplicateError), "2 destination inside source refused")
    check(not (src / "inside").exists(), "2 nothing written inside the source")


def rows_by_source(checked) -> dict:
    out: dict = {}
    for c in checked:
        out[c.source] = out.get(c.source, 0) + c.rows
    return out


def check_gate(src: Path, dst: Path) -> None:
    src_rows = rows_by_source(schema_gate.run_gate(src)[0])
    dst_checked, dst_skipped = schema_gate.run_gate(dst)
    dst_rows = rows_by_source(dst_checked)
    check(True, f"3 schema gate passes on the copy ({len(dst_checked)} files)")
    for source, n in src_rows.items():
        factor = 1 if source in ("products", "promotions") else COPIES
        check(dst_rows.get(source) == n * factor, f"3 {source}: {dst_rows.get(source)} = {factor} x {n}")
    check(not dst_skipped, f"6 no hidden paths copied ({dst_skipped[:3]})")


def check_parquet_files(src: Path, dst: Path) -> None:
    files = sorted(p for p in src.rglob("*.parquet") if not rh.hidden(p.relative_to(src)))
    bad = []
    for path in files:
        rel = path.relative_to(src)
        if path.read_bytes() != (dst / rel).read_bytes():
            bad.append(f"{rel}: copy 0 bytes differ")
        if rel.parts[0] == "reference":
            continue
        source = pq.read_table(path, partitioning=None)
        codec = pq.read_metadata(path).row_group(0).column(0).compression
        for r in range(1, COPIES):
            copy_path = dst / rh.copy_name(rel, r)
            copy = pq.read_table(copy_path, partitioning=None)
            if copy.schema != source.schema or copy.schema.metadata != source.schema.metadata:
                bad.append(f"{copy_path.name}: schema differs")
            if pq.read_metadata(copy_path).row_group(0).column(0).compression != codec:
                bad.append(f"{copy_path.name}: compression differs")
            for name in source.column_names:
                want = rh.shift_ids(source[name], r) if name in rh.ID_COLUMNS else source[name]
                if not copy[name].equals(want):
                    bad.append(f"{copy_path.name}: column {name} differs")
    check(not bad, f"4 {len(files)} source Parquet files, {COPIES} copies each: {bad[:5]}")


def check_corrections(src: Path, dst: Path) -> None:
    rel = Path("corrections/finance_corrections.csv")
    src_lines = (src / rel).read_text(encoding="utf-8").splitlines()
    dst_lines = (dst / rel).read_text(encoding="utf-8").splitlines()
    header, body = src_lines[0], [ln for ln in src_lines[1:] if ln.strip()]
    check(dst_lines[0] == header and dst_lines.count(header) == 1, "5 corrections header once")
    want = list(body)
    for r in range(1, COPIES):
        ids = rh.shift_ids(pa.array([ln.split(",", 1)[0] for ln in body]), r).to_pylist()
        want += [f"{i},{ln.split(',', 1)[1]}" for i, ln in zip(ids, body)]
    check(dst_lines[1:] == want, f"5 corrections: {len(dst_lines) - 1} rows = {COPIES} x {len(body)}, ids shifted")


def check_disjoint(src: Path) -> None:
    for folder, column in (("clickstream", "event_id"), ("orders", "order_id")):
        ids = pa.chunked_array([pq.read_table(p, columns=[column], partitioning=None)[column]
                                for p in sorted((src / folder).rglob("*.parquet"))
                                if not rh.hidden(p.relative_to(src))])
        meet = [pc.sum(pc.is_in(rh.shift_ids(ids, r), value_set=ids.combine_chunks())).as_py() for r in range(1, COPIES)]
        check(meet == [0] * (COPIES - 1), f"7 {folder}.{column}: shifted ids meeting source ids per copy {meet}")


def main() -> int:
    src = config.dataset_dir("dev")
    tmp = Path(tempfile.mkdtemp(prefix="replicate_check_"))
    check_shift()
    check_refusals(src, tmp)
    dst = tmp / "dev_x3"
    summary = rh.replicate(src, dst, COPIES)
    print(f"replicated: {summary}")
    check_gate(src, dst)
    check_parquet_files(src, dst)
    check_corrections(src, dst)
    check_disjoint(src)
    if FAILURES:
        print(f"FAIL {len(FAILURES)} check(s); output kept in {tmp}")
        return 1
    shutil.rmtree(tmp)
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
