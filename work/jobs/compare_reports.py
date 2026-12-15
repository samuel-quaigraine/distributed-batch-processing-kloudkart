"""compare_reports.py: check that two promotion reports carry the same numbers.

Proves baseline_alternative.py produces the analyst's output on data both survive.
Rules, per promotion row (matched on promo_code; both files must hold the same codes):
  * category, starts_at and the counts (views, cart_adds, purchases, orders) equal exactly;
  * revenue_ghs within 0.01 GHS (each script rounds a float sum to 2 places);
  * view_to_buy within 0.0001 (rounded to 4 places), both empty when views = 0.

    python compare_reports.py <analyst.csv> <alternative.csv>

Exit 0 when every row matches, 1 otherwise (each mismatch is logged).
"""

import sys

import pandas as pd

from common.logs import get_logger

log = get_logger("compare_reports")

KEY = "promo_code"
EXACT = ["category", "starts_at", "views", "cart_adds", "purchases", "orders"]
TOLERANCE = {"revenue_ghs": 0.01, "view_to_buy": 0.0001}


def mismatches(left: pd.DataFrame, right: pd.DataFrame) -> list[str]:
    """Every difference between the two reports, as readable lines."""
    problems = []
    only_left = sorted(set(left[KEY]) - set(right[KEY]))
    only_right = sorted(set(right[KEY]) - set(left[KEY]))
    if only_left or only_right:
        problems.append(f"promo codes only in analyst: {only_left}; only in alternative: {only_right}")
    both = left.merge(right, on=KEY, suffixes=("_a", "_b"))
    for col in EXACT:
        diff = both[both[f"{col}_a"].astype(str) != both[f"{col}_b"].astype(str)]
        problems += [f"{r[KEY]} {col}: {r[f'{col}_a']} != {r[f'{col}_b']}" for _, r in diff.iterrows()]
    for col, tol in TOLERANCE.items():
        a, b = both[f"{col}_a"], both[f"{col}_b"]
        bad = (a.isna() != b.isna()) | ((a - b).abs() > tol)
        problems += [f"{r[KEY]} {col}: {r[f'{col}_a']} vs {r[f'{col}_b']}" for _, r in both[bad].iterrows()]
    return problems


def main() -> int:
    if len(sys.argv) != 3:
        log.error("usage: compare_reports.py <analyst.csv> <alternative.csv>")
        return 2
    left, right = pd.read_csv(sys.argv[1]), pd.read_csv(sys.argv[2])
    problems = mismatches(left, right)
    for line in problems:
        log.error("MISMATCH %s", line)
    log.info("compared %d analyst rows with %d alternative rows: %s",
             len(left), len(right), "MATCH" if not problems else f"{len(problems)} mismatches")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
