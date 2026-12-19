# suite: no-lake (run by work/run/tests.sh)
"""A full build writes events before products and promotions (drill 1 follow-up). No lake access, no Spark job.

    spark-submit /home/jovyan/work/tests/check_build_order.py     (exit 0 = pass)

Why: drill 1 killed a full rebuild during the events write. Events were never half-written, but
products and promotions had already been committed by the killed run (same content, new run id), so a
kill left two tables changed (postmortems/2026-12-18-drill1-killed-events-write.md, actions). Events
read neither table, so loading them first means a kill in the longest step leaves those two untouched.
Order lines still need promotions (unknown promotion codes stop the run), so reference stays before them.

Every load, reconcile and lift call in build_history is replaced by a recorder; full_build is called as
a full rebuild and as --from-step events / order_lines. Expected (written before the change):
  o1  full rebuild: events, products, promotions, order_lines, reconcile, promo -> before: FAIL
      (products and promotions came first)
  o2  --from-step events: products and promotions reused (not loaded), events then order_lines
  o3  --from-step order_lines: events, products and promotions all reused; order_lines loaded
  o4  the cases cover every value of build_history.LOAD_STEPS, so a step added later fails this check
      until its expected order is written here
"""

import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import jobs_path  # noqa: E402,F401  (work/jobs and work/tests on sys.path)

import build_history as bh  # noqa: E402

calls: list[str] = []


def recorder(name, result=None):
    def fn(*_args, **_kwargs):
        calls.append(name)
        return result
    return fn


def patch() -> None:
    bh.load_products = recorder("products", {"source": "products", "curated": 1})
    bh.load_promotions = recorder("promotions", {"source": "promotions", "curated": 1})
    bh.load_events.load_events = recorder("events", {})
    bh.load_events.files_by_platform = lambda checked: {}
    bh.orders_and_corrections = recorder("order_lines", {})
    bh.reconcile_all = recorder("reconcile")
    bh.promo_performance.build = recorder("promo", {})
    bh.current_snapshot = lambda spark, table: 1
    bh.reuse = lambda spark, ns, table, from_step: calls.append(f"reuse:{table}") or 1
    bh.reused_reference = lambda spark, ns, raw: []


def run(from_step: str) -> list[str]:
    calls.clear()
    args = SimpleNamespace(from_step=from_step, dataset="dev", deep_reconcile=False)
    bh.full_build(None, Path("/nowhere"), "lake.t", args, "run-1", [], Counter())
    return list(calls)


def main() -> int:
    patch()
    cases = {
        "o1": ("reference", ["events", "products", "promotions", "order_lines", "reconcile", "promo"]),
        "o2": ("events", ["events", "reuse:products", "reuse:promotions", "order_lines", "reconcile", "promo"]),
        "o3": ("order_lines", ["reuse:events", "reuse:products", "reuse:promotions", "order_lines", "reconcile",
                               "promo"]),
    }
    failures = []
    covered = {from_step for from_step, _ in cases.values()}
    if covered != set(bh.LOAD_STEPS):
        failures.append(f"o4: cases cover {sorted(covered)}, LOAD_STEPS is {list(bh.LOAD_STEPS)}")
    for name, (from_step, want) in cases.items():
        got = run(from_step)
        if got != want:
            failures.append(f"{name} (--from-step {from_step}): got {got}, want {want}")
    for f in failures:
        print("FAIL", f)
    print("PASS" if not failures else f"FAILED {len(failures)} case(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
