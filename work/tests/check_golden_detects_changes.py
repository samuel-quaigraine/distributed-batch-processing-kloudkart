# suite: lake (reads a built lake; run on its own, PIPELINE.md "Tests")
"""check_golden's comparison must FAIL on any changed count, hash, missing group or promo row (no Spark).

    spark-submit /home/jovyan/work/tests/check_golden_detects_changes.py --dataset dev   # exit 0 = every change caught
"""
import argparse
import copy
import json
import sys

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

from check_golden import compare_groups, compare_promo  # noqa: E402
from golden_snapshot import GOLDEN_DIR  # noqa: E402


def cases(gold: dict) -> list[tuple[str, dict]]:
    key = sorted(gold["events"])[0]
    out = []
    for field, value in (("n", -1), ("business", "0"), ("lineage", "0"), ("detail", "x")):
        c = copy.deepcopy(gold["events"])
        c[key][field] = value
        out.append((f"events {key} {field} changed", c))
    c = copy.deepcopy(gold["events"])
    del c[key]
    out.append((f"events {key} missing", c))
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ds = ap.parse_args().dataset
    gold = json.loads((GOLDEN_DIR / f"{ds}.json").read_text(encoding="utf-8"))["fingerprints"]
    promo = json.loads((GOLDEN_DIR / f"{ds}_promo_performance.json").read_text(encoding="utf-8"))
    missed = [name for name, now in cases(gold) if not compare_groups("events", gold["events"], now, False)]
    changed = copy.deepcopy(promo)
    changed[0]["views"] = "-1"
    if not compare_promo(promo, changed):
        missed.append("promo_performance row changed")
    if compare_groups("events", gold["events"], gold["events"], False) or compare_promo(promo, promo):
        missed.append("identical input reported as a difference")
    print("PASS: every change detected" if not missed else f"FAIL: not detected {missed}")
    return 0 if not missed else 1


if __name__ == "__main__":
    sys.exit(main())
