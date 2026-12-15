"""Profiling step 1-2: inventory every generator file and group files by schema.

Reads Parquet footers only (no row data), so it is fast and memory-light.
Footer schema discovery is allowed while profiling; the pipeline itself
declares explicit schemas (work/jobs/schemas.py).

Read only: never writes under the data folder.

Run inside the spark container:
    python /home/jovyan/work/jobs/profiling/inventory.py --dataset dev
Writes work/reports/inventory_<dataset>.json and prints a summary.

Edge cases: hidden paths (.ipynb_checkpoints, _SUCCESS) are listed as stray
files and not scanned; CSVs are inventoried by size and line count only.
"""

import argparse
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # work/jobs
from common.logs import get_logger, step  # noqa: E402

DATA_ROOT = Path("/home/jovyan/data")
REPORT_DIR = Path(__file__).resolve().parents[2] / "reports"   # work/reports


def layout_of(rel: Path) -> str:
    """Name the partition layout from the first partition folder, e.g. 'year=/month='."""
    keys = [p.split("=")[0] + "=" for p in rel.parts[1:-1] if "=" in p]
    return "/".join(keys) or "(flat)"


def is_hidden(rel: Path) -> bool:
    return any(part.startswith((".", "_")) for part in rel.parts)


def scan_parquet(path: Path) -> dict:
    meta = pq.read_metadata(path)
    schema = meta.schema.to_arrow_schema()
    return {
        "rows": meta.num_rows,
        "row_groups": meta.num_row_groups,
        "created_by": meta.created_by,
        "schema": [f"{f.name}:{f.type}{'' if f.nullable else ' not null'}" for f in schema],
    }


def size_stats(sizes: list[int]) -> dict:
    return {"min": min(sizes), "median": int(statistics.median(sizes)),
            "max": max(sizes), "total": sum(sizes)}


def inventory(dataset_dir: Path) -> dict:
    files, stray = [], []
    for path in sorted(p for p in dataset_dir.rglob("*") if p.is_file()):
        rel = path.relative_to(dataset_dir)
        entry = {"path": str(rel), "source": rel.parts[0], "bytes": path.stat().st_size}
        if is_hidden(rel):
            stray.append(entry)
            continue
        if path.suffix == ".parquet":
            entry.update(layout=layout_of(rel), partition=str(rel.parent), **scan_parquet(path))
        else:
            with path.open("rb") as fh:
                entry.update(layout="(csv)", lines=sum(1 for _ in fh))
        files.append(entry)
    return {"files": files, "stray": stray}


def summarise(files: list[dict]) -> dict:
    """Per source and layout: counts and sizes; per distinct schema: where it occurs."""
    groups = defaultdict(list)
    for f in files:
        groups[(f["source"], f["layout"])].append(f)
    summary = {}
    for (source, layout), items in sorted(groups.items()):
        schemas = defaultdict(list)
        for f in items:
            if "schema" in f:
                schemas[json.dumps(f["schema"])].append(f["partition"])
        summary[f"{source} {layout}"] = {
            "files": len(items),
            "bytes": size_stats([f["bytes"] for f in items]),
            "rows": sum(f.get("rows", f.get("lines", 0)) for f in items),
            "partitions": len({f.get("partition") for f in items}),
            "first_partition": min(f.get("partition", f["path"]) for f in items),
            "last_partition": max(f.get("partition", f["path"]) for f in items),
            "schemas": [{"columns": json.loads(s), "files": len(p), "first": min(p), "last": max(p)}
                        for s, p in schemas.items()],
        }
    return summary


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dataset", required=True, choices=["dev", "history"])
    args = ap.parse_args()
    log = get_logger(f"profile_inventory_{args.dataset}")

    with step(log, f"inventory {args.dataset}") as s:
        result = inventory(DATA_ROOT / args.dataset)
        result["summary"] = summarise(result["files"])
        s["files"] = len(result["files"])
        s["stray"] = len(result["stray"])

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = REPORT_DIR / f"inventory_{args.dataset}.json"
    out.write_text(json.dumps(result, indent=1))
    log.info("summary %s", json.dumps({"summary": result["summary"], "stray": result["stray"]}))
    log.info("wrote %s", out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
