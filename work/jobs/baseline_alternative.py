"""baseline_alternative.py: Adwoa's promotion report, rewritten to fit one small machine.

The single-machine alternative for Phase 2 (plain Pandas + pyarrow, both already in the
image; nothing installed). It reproduces analyst_promo_report.py's output on purpose,
its logic flaws included (local promo times vs UTC events, re-exported orders counted
twice, the app-order time shift); Phase 3 fixes the logic. Only the memory use changes:

  * read only the columns the report uses, one batch of rows at a time;
  * keep only rows whose timestamp falls inside some promotion window, because the
    report never looks at any other row;
  * then run the analyst's own join and per-promotion loop on that small remainder.

Equivalence with the analyst's script, step by step:
  * Times: old-platform event_ts has no time zone, new-platform event_ts is UTC. The
    analyst concatenates both (object dtype), then to_datetime(utc=True) and drops the
    zone: naive values stay as they are, UTC values become UTC wall-clock. Converting
    per batch does the same per value. order_ts has no time zone in either version.
  * Rows: same files in the same sorted order, rows in file order, so every surviving
    row keeps its relative position and the float sums add in the same order.
  * A NaT timestamp is outside every window in both versions.
Checked by compare_reports.py on a scale both scripts survive.

    python baseline_alternative.py --data /home/jovyan/data/history --out report.csv

Edge cases: a timestamp column of an unexpected type stops the run loudly (a changed
export must not silently change the numbers); an empty folder stops the run loudly.
"""

import argparse
import glob
import os

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from common.logs import get_logger, step

log = get_logger("baseline_alternative")

BATCH_ROWS = 1_000_000   # bounds memory per read; a full-history month file is ~3-4M rows
EVENT_COLUMNS = ["event_ts", "product_id", "event_type"]
ORDER_COLUMNS = ["order_ts", "order_id", "product_id", "quantity", "unit_price_ghs",
                 "discount_ghs", "status"]
NAIVE_TS = pa.timestamp("us")
UTC_TS = pa.timestamp("us", tz="UTC")


def promo_windows(promos: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Union of all promotion windows as sorted, non-overlapping [start, end) arrays."""
    spans = sorted(zip(promos["starts_at_local"], promos["ends_at_local"]))
    merged: list[list] = []
    for start, end in spans:
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    starts = np.array([s for s, _ in merged], dtype="datetime64[ns]")
    ends = np.array([e for _, e in merged], dtype="datetime64[ns]")
    return starts, ends


def in_any_window(ts: np.ndarray, starts: np.ndarray, ends: np.ndarray) -> np.ndarray:
    """True where ts lies in some [start, end). NaT sorts last and fails `< end`."""
    idx = np.searchsorted(starts, ts, side="right") - 1
    return (idx >= 0) & (ts < ends[np.clip(idx, 0, None)])


def to_naive_ns(col: pd.Series, arrow_type: pa.DataType, ts_name: str, path: str) -> np.ndarray:
    """The analyst's time rule: naive stays as-is, UTC becomes UTC wall-clock."""
    if arrow_type == NAIVE_TS:
        return col.to_numpy(dtype="datetime64[ns]")
    if arrow_type == UTC_TS:
        return col.dt.tz_convert("UTC").dt.tz_localize(None).to_numpy(dtype="datetime64[ns]")
    raise TypeError(f"{path}: {ts_name} is {arrow_type}, expected {NAIVE_TS} or {UTC_TS}")


def load_in_windows(folder: str, columns: list[str], ts_name: str,
                    starts: np.ndarray, ends: np.ndarray) -> tuple[pd.DataFrame, int]:
    """Read only `columns`, batch by batch, keeping rows inside a promotion window."""
    files = sorted(glob.glob(os.path.join(folder, "**", "*.parquet"), recursive=True))
    if not files:
        raise FileNotFoundError(f"no Parquet files under {folder}")
    kept, rows_read = [], 0
    for path in files:
        pfile = pq.ParquetFile(path)
        ts_type = pfile.schema_arrow.field(ts_name).type
        for batch in pfile.iter_batches(batch_size=BATCH_ROWS, columns=columns):
            frame = batch.to_pandas()
            rows_read += len(frame)
            ts = to_naive_ns(frame[ts_name], ts_type, ts_name, path)
            mask = in_any_window(ts, starts, ends)
            if mask.any():
                frame = frame[mask].copy()
                frame[ts_name] = ts[mask]
                kept.append(frame)
    log.info("%s: %d files, %d rows read, %d rows in a promotion window",
             folder, len(files), rows_read, sum(len(k) for k in kept))
    if not kept:
        return pd.DataFrame(columns=columns), rows_read
    return pd.concat(kept, ignore_index=True), rows_read


def promo_rows(promos: pd.DataFrame, events: pd.DataFrame, orders: pd.DataFrame) -> list[dict]:
    """The analyst's per-promotion loop, unchanged in logic."""
    rows = []
    for p in promos.itertuples():
        in_win = (events["event_ts"] >= p.starts_at_local) & (events["event_ts"] < p.ends_at_local)
        ev = events[in_win]
        if p.category != "ALL":
            ev = ev[ev["category"] == p.category]
        o_win = (orders["order_ts"] >= p.starts_at_local) & (orders["order_ts"] < p.ends_at_local)
        od = orders[o_win & (orders["status"] != "cancelled")]
        if p.category != "ALL":
            od = od[od["category"] == p.category]
        views = int((ev["event_type"] == "page_view").sum())
        carts = int((ev["event_type"] == "cart_add").sum())
        buys = int((ev["event_type"] == "purchase").sum())
        rows.append({
            "promo_code": p.promo_code, "category": p.category,
            "starts_at": p.starts_at_local, "views": views, "cart_adds": carts,
            "purchases": buys, "orders": od["order_id"].nunique(),
            "revenue_ghs": round(od["revenue"].sum(), 2),
            "view_to_buy": round(buys / views, 4) if views else None,
        })
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    with step(log, "reference"):
        products = pd.read_parquet(os.path.join(args.data, "reference", "products.parquet"),
                                   columns=["product_id", "category"])
        promos = pd.read_csv(os.path.join(args.data, "reference", "promotions.csv"),
                             parse_dates=["starts_at_local", "ends_at_local"])
        starts, ends = promo_windows(promos)
    with step(log, "events") as s:
        events, s["rows_read"] = load_in_windows(os.path.join(args.data, "clickstream"),
                                                 EVENT_COLUMNS, "event_ts", starts, ends)
        events = events.merge(products, on="product_id", how="left")
        s["rows_kept"] = len(events)
    with step(log, "orders") as s:
        orders, s["rows_read"] = load_in_windows(os.path.join(args.data, "orders"),
                                                 ORDER_COLUMNS, "order_ts", starts, ends)
        orders["revenue"] = (orders["quantity"] * orders["unit_price_ghs"].astype(float)
                             - orders["discount_ghs"].astype(float))
        orders = orders.merge(products, on="product_id", how="left")
        s["rows_kept"] = len(orders)
    with step(log, "report") as s:
        rows = promo_rows(promos, events, orders)
        pd.DataFrame(rows).to_csv(args.out, index=False)
        s["promotions"] = len(rows)


if __name__ == "__main__":
    main()
