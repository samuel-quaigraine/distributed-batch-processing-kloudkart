"""duckdb_events.py: the events side of baseline_duckdb.py (decision 4.d1, 4.d2), split out for size.

load_events: view ev, valid in-history events of both platforms in one vocabulary (steps/load_events.py).
dedup_events_by_month: the repeat check (F-05), one month at a time, through files in a work folder.
A repeat is an identical row, so it has the same time and the same month: month by month equals the
whole history, and memory is bounded by the largest month (the whole-history check ran out of
1.3 GiB at 3x, evidence/phase4_duckdb_scale_3.0x_r1.log).
Edge cases: an event name outside the mapping stops (BaselineStopError); a month with no events has
no folder; NULL ids or times are dropped as in Spark.
"""

from datetime import date
from pathlib import Path

HISTORY_START, HISTORY_END_EXCLUSIVE = "2024-10-01", "2026-10-01"   # = config.py; config imports Spark, absent on the laptop


class BaselineStopError(RuntimeError):
    """A rule the Spark pipeline stops on; nothing has been written."""


def require_none(con, sql: str, what: str) -> None:
    n = con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]
    if n:
        raise BaselineStopError(f"{n} {what}")


def load_events(con, data: Path) -> None:
    """View ev: valid, in-history events of both platforms, one vocabulary, UTC times."""
    con.execute(f"""
        CREATE VIEW ev_all AS
        SELECT event_id, event_type AS raw_type, 'old' AS platform, CAST(event_ts AS TIMESTAMP) AS ts, product_id, order_id
        FROM read_parquet('{data}/clickstream/year=*/month=*/*.parquet', hive_partitioning = false)
        UNION ALL
        SELECT event_id, event_type, 'new', CAST(event_ts AS TIMESTAMP), product_id, order_id
        FROM read_parquet('{data}/clickstream/ingest_date=*/*.parquet', hive_partitioning = false)""")
    con.execute(f"""
        CREATE VIEW ev AS
        SELECT event_id, ts, product_id, order_id,
               CASE WHEN platform = 'new' AND raw_type = 'view' THEN 'page_view'
                    WHEN platform = 'new' AND raw_type = 'add_to_cart' THEN 'cart_add'
                    WHEN platform = 'new' AND raw_type IN ('search', 'purchase', 'wishlist') THEN raw_type
                    WHEN platform = 'old' AND raw_type IN ('page_view', 'cart_add', 'search', 'purchase', 'wishlist')
                         THEN raw_type END AS event_type
        FROM ev_all
        WHERE event_id IS NOT NULL AND ts IS NOT NULL
          AND ts >= TIMESTAMP '{HISTORY_START}' AND ts < TIMESTAMP '{HISTORY_END_EXCLUSIVE}'""")
    require_none(con, "SELECT 1 FROM ev WHERE event_type IS NULL", "events with a name outside the mapping")


def dedup_events_by_month(con, work: Path) -> dict[date, int]:
    """View evd: the events once each, de-duplicated month by month; returns distinct event_ids per day."""
    stage, dedup = work / "ev_stage", work / "ev_dedup"
    con.execute(f"""COPY (SELECT event_id, ts, event_type, product_id, strftime(ts, '%Y-%m') AS month FROM ev)
                    TO '{stage}' (FORMAT parquet, PARTITION_BY (month))""")
    daily: dict[date, int] = {}
    for folder in sorted(stage.glob("month=*")):
        out = dedup / folder.name
        out.mkdir(parents=True)
        con.execute(f"""COPY (SELECT DISTINCT event_id, ts, event_type, product_id
                              FROM read_parquet('{folder}/*.parquet', hive_partitioning = false))
                        TO '{out}/part.parquet' (FORMAT parquet)""")
        daily.update(con.execute(f"SELECT CAST(ts AS DATE), count(DISTINCT event_id) FROM read_parquet('{out}/part.parquet') "
                                 "GROUP BY 1").fetchall())
    con.execute(f"CREATE VIEW evd AS SELECT * FROM read_parquet('{dedup}/*/part.parquet', hive_partitioning = false)")
    return daily
