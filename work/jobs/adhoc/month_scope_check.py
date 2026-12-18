"""Read-only check of steps/month_scope.py: ranges, validation and the dev read set per month.

    spark-submit /home/jovyan/work/scratch/month_scope_check.py
No Spark session: the gate reads Parquet footers with pyarrow only.
"""

import sys

sys.path.insert(0, "/home/jovyan/work/jobs")

import config  # noqa: E402
from schema_gate import run_gate  # noqa: E402
from steps import month_scope as ms  # noqa: E402

fails = []
for month, want in {"2024-10": ("2024-10-01 00:00:00", "2024-11-01 00:00:00"),
                    "2025-12": ("2025-12-01 00:00:00", "2026-01-01 00:00:00")}.items():
    got = tuple(str(t) for t in ms.bounds(month))
    print("BOUNDS", month, got)
    fails += [f"bounds {month} {got}"] if got != want else []
print("RAW_RANGE 2026-03", [str(t) for t in ms.order_raw_range("2026-03")])
print("PURCHASE_RANGE 2026-03", [str(t) for t in ms.purchase_range("2026-03")])
print("LANDING_RANGE 2024-10", [str(t) for t in ms.landing_range("2024-10")])
print("LANDING_RANGE 2026-09", [str(t) for t in ms.landing_range("2026-09")])
for bad in ("2024-09", "2026-10", "2026-3", "x"):
    try:
        ms.validate(bad)
        fails.append(f"validate accepted {bad}")
    except ms.MonthError as exc:
        print("REFUSED", bad, "-", exc)

full, _ = run_gate(config.dataset_dir("dev"))
for month in ("2024-10", "2025-07", "2025-11", "2026-02", "2026-03", "2026-09"):
    part, _ = run_gate(config.dataset_dir("dev"), lambda rel, m=month: ms.in_read_set(rel, m))
    by = {}
    for c in part:
        by.setdefault(c.source, []).append("/".join(c.path.split("/clickstream/")[-1].split("/")[:-1]) if "clickstream" in c.path else c.path)
    old = sorted(set(by.get("events_old", [])))
    new = sorted(set(by.get("events_new", [])))
    others = {s: len(v) for s, v in by.items() if not s.startswith("events")}
    print(f"READ_SET {month}: old folders {old}; new folders {len(new)} "
          f"({new[0] if new else '-'} .. {new[-1] if new else '-'}); other files {others}")
    if others != {s: sum(1 for c in full if c.source == s) for s in others}:
        fails.append(f"{month}: non-clickstream files differ from the full gate")
print("FULL_GATE files", len(full))
for f in fails:
    print("FAIL", f)
print("PASS" if not fails else f"{len(fails)} FAILURES")
sys.exit(1 if fails else 0)
