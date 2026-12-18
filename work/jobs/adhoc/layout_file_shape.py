"""Read-only: why the submitted events table reads slower than the Phase 4 day copy (Phase 7, A1).

    spark-submit /home/jovyan/work/jobs/adhoc/layout_file_shape.py [day, default 2026-03-15]

For one day, the data file of lake.kk.events (the submitted table) and of lake.kk_layout.events_day (the
Phase 4 copy, by day): file size, rows, row groups, whether event_ts is sorted inside the file, and how
far the row groups' event_ts ranges overlap (overlap defeats min/max pruning). Also, over each whole
table: files, row groups and average row-group size from the footers of 30 sampled files.
Writes nothing; prints its findings (saved as evidence/phase7_layout_file_shape.txt).
"""
import random
import sys

import pyarrow.parquet as pq

sys.path.insert(0, "/home/jovyan/work/jobs")
import config  # noqa: E402

DAY = sys.argv[1] if len(sys.argv) > 1 else "2026-03-15"
TABLES = {"submitted": "lake.kk.events", "phase4_day_copy": "lake.kk_layout.events_day"}


def local(path: str) -> str:
    return path.replace("file:", "", 1)


def shape(path: str) -> str:
    f = pq.ParquetFile(local(path))
    md = f.metadata
    col = md.schema.to_arrow_schema().get_field_index("event_ts")
    ranges = [(md.row_group(i).column(col).statistics.min, md.row_group(i).column(col).statistics.max)
              for i in range(md.num_row_groups)]
    overlaps = sum(1 for a, b in zip(ranges, ranges[1:]) if b[0] < a[1])
    ts = f.read(columns=["event_ts"]).column(0).to_pylist()
    is_sorted = all(x <= y for x, y in zip(ts, ts[1:]))
    return (f"size {sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups)) / 2**20:.1f} MB "
            f"uncompressed, rows {md.num_rows:,}, row groups {md.num_row_groups}, event_ts sorted {is_sorted}, "
            f"row groups overlapping the next {overlaps} of {max(md.num_row_groups - 1, 0)}")


def main() -> None:
    spark = config.spark_session("layout_file_shape")
    for label, table in TABLES.items():
        files = spark.sql(f"SELECT file_path, file_size_in_bytes, record_count FROM {table}.files").collect()
        day_files = [r.file_path for r in files if f"event_ts_day={DAY}" in r.file_path]
        print(f"{label} ({table}): {len(files)} files, {sum(r.file_size_in_bytes for r in files) / 2**20:,.1f} MB on disk")
        for p in day_files:
            print(f"  {DAY}: {shape(p)}")
        sample = random.Random(7).sample(files, min(30, len(files)))
        groups = [pq.ParquetFile(local(r.file_path)).metadata.num_row_groups for r in sample]
        print(f"  30 sampled files: row groups per file min {min(groups)} median {sorted(groups)[len(groups) // 2]} "
              f"max {max(groups)}; mean file {sum(r.file_size_in_bytes for r in sample) / len(sample) / 2**20:.2f} MB")
    spark.stop()


if __name__ == "__main__":
    main()
