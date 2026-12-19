# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""Compare the current curated tables with the golden fingerprints (read only). Exit 0 = PASS.

    spark-submit /home/jovyan/work/tests/check_golden.py --dataset dev [--skip-detail]

Prints PASS or FAIL per table and group (month, or source|reason|month for rejects), naming which
of n / business / lineage / detail differs. promo_performance is compared row by row, both ways.
Deliberate changes: raw-row identity is compared through {ns}.source_files once the tables carry
file_id instead of source_file (golden_fingerprints.with_lineage). The reason_detail text of repeats
names the kept copy; if its format changes on purpose, that comparison is reported as DETAIL-FORMAT
for the caller to judge, not silently passed (--skip-detail lists it without failing).
"""

import argparse
import json
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import config  # noqa: E402
from golden_fingerprints import fingerprints, promo_rows  # noqa: E402
from golden_snapshot import GOLDEN_DIR  # noqa: E402


def compare_groups(table: str, gold: dict, now: dict, skip_detail: bool) -> list[str]:
    fails = []
    for key in sorted(set(gold) | set(now)):
        g, c = gold.get(key), now.get(key)
        if g is None or c is None:
            fails.append(f"FAIL {table} {key}: {'missing now' if c is None else 'not in golden'}")
            continue
        diff = [f for f in g if g[f] != c.get(f)]
        if diff == ["detail"] and skip_detail:
            print(f"DETAIL-FORMAT {table} {key}: reason_detail text differs (format change, listed not failed)")
        elif diff:
            fails.append(f"FAIL {table} {key}: {', '.join(f'{f} {g[f]} -> {c.get(f)}' for f in diff)}")
    status = "FAIL" if fails else "PASS"
    print(f"{status} {table}: {len(gold)} golden groups, {len(now)} now")
    return fails


def compare_promo(gold: list[dict], now: list[dict]) -> list[str]:
    key = lambda rows: {json.dumps(r, sort_keys=True) for r in rows}   # noqa: E731
    only_gold, only_now = key(gold) - key(now), key(now) - key(gold)
    print(f"{'FAIL' if only_gold or only_now else 'PASS'} promo_performance: {len(gold)} golden rows, "
          f"{len(now)} now; golden EXCEPT now = {len(only_gold)}, now EXCEPT golden = {len(only_now)}")
    return [f"FAIL promo_performance row: {r}" for r in sorted(only_gold | only_now)][:10]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True, choices=sorted(config.NAMESPACES))
    ap.add_argument("--skip-detail", action="store_true", help="list reason_detail format changes without failing")
    args = ap.parse_args()
    gold = json.loads((GOLDEN_DIR / f"{args.dataset}.json").read_text(encoding="utf-8"))
    gold_promo = json.loads((GOLDEN_DIR / f"{args.dataset}_promo_performance.json").read_text(encoding="utf-8"))
    spark = config.spark_session(f"check_golden_{args.dataset}")
    ns = config.namespace(args.dataset)
    now = fingerprints(spark, ns)
    fails = []
    for table, groups in gold["fingerprints"].items():
        fails += compare_groups(table, groups, now.get(table, {}), args.skip_detail)
    fails += compare_promo(gold_promo, promo_rows(spark, ns))
    for line in fails[:40]:
        print(line)
    print("PASS" if not fails else f"FAIL ({len(fails)} differences)")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
