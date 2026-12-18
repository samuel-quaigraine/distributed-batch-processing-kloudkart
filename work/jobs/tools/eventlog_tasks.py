"""Per-task detail for chosen stages of one Spark event log (read only). Output for the final series: evidence/final_rebuild_history_run2_tasks.txt.

    docker compose exec -T spark python3 /home/jovyan/work/jobs/tools/eventlog_tasks.py \
        /home/jovyan/lake/spark-events/eventlog_v2_local-<epoch ms> <stage ids, comma-separated>
"""
import json
import subprocess
import sys
from collections import defaultdict
from pathlib import Path


def events(folder):
    for part in sorted(Path(folder).glob("events_*")):
        raw = subprocess.run(["zstd", "-dc", str(part)], capture_output=True, check=True).stdout
        for line in raw.decode().splitlines():
            if line.strip():
                yield json.loads(line)


def main():
    folder, wanted = sys.argv[1], {int(s) for s in sys.argv[2].split(",")}
    tasks = defaultdict(list)
    rdd_info = {}
    for e in events(folder):
        ev = e.get("Event")
        if ev == "SparkListenerStageCompleted" and e["Stage Info"]["Stage ID"] in wanted:
            si = e["Stage Info"]
            rdd_info[si["Stage ID"]] = [(r["RDD ID"], r["Name"], r.get("Number of Partitions"))
                                        for r in si["RDD Info"]][:12]
        if ev != "SparkListenerTaskEnd" or e["Stage ID"] not in wanted:
            continue
        ti, m = e["Task Info"], e.get("Task Metrics") or {}
        inp = m.get("Input Metrics", {})
        shr = m.get("Shuffle Read Metrics", {})
        blocks = [(b["Block ID"], b["Status"].get("Disk Size", 0), b["Status"].get("Memory Size", 0))
                  for b in m.get("Updated Blocks", [])]
        tasks[e["Stage ID"]].append(dict(
            idx=ti["Index"], dur=(ti["Finish Time"] - ti["Launch Time"]) / 1000,
            launch=ti["Launch Time"], finish=ti["Finish Time"],
            run=m.get("Executor Run Time", 0) / 1000, gc=m.get("JVM GC Time", 0) / 1000,
            in_mb=inp.get("Bytes Read", 0) / 2**20, in_rows=inp.get("Records Read", 0),
            shr_mb=(shr.get("Local Bytes Read", 0) + shr.get("Remote Bytes Read", 0)) / 2**20,
            shr_rows=shr.get("Total Records Read", 0),
            spill_disk=m.get("Disk Bytes Spilled", 0) / 2**20,
            blk_disk=sum(b[1] for b in blocks) / 2**20, blk_mem=sum(b[2] for b in blocks) / 2**20))
    for sid in sorted(tasks):
        ts = tasks[sid]
        start, end = min(t["launch"] for t in ts), max(t["finish"] for t in ts)
        emit(f"== stage {sid}: {len(ts)} tasks, wall {(end - start) / 1000:.1f} s, "
              f"sum run {sum(t['run'] for t in ts):.0f} s, sum gc {sum(t['gc'] for t in ts):.0f} s, "
              f"in {sum(t['in_mb'] for t in ts):.0f} MB / {sum(t['in_rows'] for t in ts) / 1e6:.1f}M rows, "
              f"shuffle read {sum(t['shr_mb'] for t in ts):.0f} MB / {sum(t['shr_rows'] for t in ts) / 1e6:.1f}M rows, "
              f"cache to disk {sum(t['blk_disk'] for t in ts):.0f} MB, cache in mem {sum(t['blk_mem'] for t in ts):.0f} MB")
        emit(f"   rdds: {rdd_info.get(sid)}")
        heavy = [t for t in ts if t["run"] >= 5]
        emit(f"   tasks >= 5 s run: {len(heavy)}, their run sum {sum(t['run'] for t in heavy):.0f} s; "
              f"index range {min((t['idx'] for t in heavy), default=None)}-{max((t['idx'] for t in heavy), default=None)}")
        # when were cores idle: busy-core seconds against 4 x wall
        emit(f"   core use: {sum(t['dur'] for t in ts):.0f} task-s over 4 x {(end - start) / 1000:.0f} s = "
              f"{sum(t['dur'] for t in ts) / (4 * (end - start) / 1000):.0%}")
        emit("   top 12 by run s: idx run gc in_MB in_rows shr_MB shr_rows cache_disk_MB cache_mem_MB")
        for t in sorted(ts, key=lambda t: -t["run"])[:12]:
            emit(f"     {t['idx']:4d} {t['run']:6.1f} {t['gc']:5.1f} {t['in_mb']:7.1f} {t['in_rows']:10d} "
                  f"{t['shr_mb']:7.1f} {t['shr_rows']:10d} {t['blk_disk']:7.1f} {t['blk_mem']:7.1f}")


def emit(line: str) -> None:
    """Write one report line to stdout: the report is redirected into an evidence file, not logged."""
    sys.stdout.write(line + "\n")


if __name__ == "__main__":
    main()
