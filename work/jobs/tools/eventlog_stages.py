"""Summarise a Spark event log per stage (read only): time, data moved, spill, task skew.

    docker compose exec -T spark python3 /home/jovyan/work/jobs/tools/eventlog_stages.py \
        /home/jovyan/lake/spark-events/eventlog_v2_local-<epoch ms> /home/jovyan/work/scratch/<steps>.txt > out.txt

Step boundaries: lines "HH:MM:SS step" (UTC, same day as the run), copied from the job's START lines.
The file must sit under work/ (evidence/ is not mounted in the container). The boundary files of
the reported runs are kept as evidence/phase4_eventlog_steps_<run>.txt, the outputs as
evidence/phase4_why_slow_*_stages.txt.
Edge cases: a stage that starts before the first boundary is labelled "before first step"; stages
shorter than 1 s are left out of the stage list but counted in the per-step totals; a run still in
progress lacks its unfinished stages.
"""
import json
import statistics
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ACC = {"internal.metrics.input.bytesRead": "in_b", "internal.metrics.input.recordsRead": "in_r",
       "internal.metrics.shuffle.write.bytesWritten": "shw_b",
       "internal.metrics.shuffle.write.recordsWritten": "shw_r",
       "internal.metrics.shuffle.read.localBytesRead": "shr_b",
       "internal.metrics.shuffle.read.remoteBytesRead": "shr_b",
       "internal.metrics.memoryBytesSpilled": "spill_mem", "internal.metrics.diskBytesSpilled": "spill_disk",
       "internal.metrics.output.bytesWritten": "out_b", "internal.metrics.executorRunTime": "run_ms",
       "internal.metrics.jvmGCTime": "gc_ms"}


def events(folder: Path):
    for part in sorted(folder.glob("events_*")):
        raw = subprocess.run(["zstd", "-dc", str(part)], capture_output=True, check=True).stdout
        for line in raw.decode().splitlines():
            if line.strip():
                yield json.loads(line)


def mb(b: float) -> str:
    return f"{b / 1e6:,.0f}"


def read_log(folder: Path):
    """Stages (metrics), task durations per stage, job descriptions, stage -> job, and the run's day."""
    stages, tasks, job_desc, stage_job = {}, defaultdict(list), {}, {}
    day = None
    for e in events(folder):
        kind = e["Event"]
        if kind == "SparkListenerApplicationStart":
            day = datetime.fromtimestamp(e["Timestamp"] / 1000, timezone.utc).date()
        elif kind == "SparkListenerJobStart":
            props = e.get("Properties") or {}
            job_desc[e["Job ID"]] = props.get("spark.job.description") or props.get("callSite.short", "")
            for sid in e["Stage IDs"]:
                stage_job[sid] = e["Job ID"]
        elif kind == "SparkListenerTaskEnd":
            info = e["Task Info"]
            tasks[e["Stage ID"]].append((info["Finish Time"] - info["Launch Time"]) / 1000)
        elif kind == "SparkListenerStageCompleted":
            si = e["Stage Info"]
            m = defaultdict(float)
            for a in si.get("Accumulables", []):
                if a.get("Name") in ACC:
                    m[ACC[a["Name"]]] += float(a.get("Value") or 0)
            stages[si["Stage ID"]] = {"name": si["Stage Name"], "tasks": si["Number of Tasks"],
                                      "start": si.get("Submission Time", 0) / 1000,
                                      "end": si.get("Completion Time", 0) / 1000, **m}
    return stages, tasks, job_desc, stage_job, day


def read_bounds(bounds_file: Path, day) -> list[tuple[float, str]]:
    bounds = []
    for line in bounds_file.read_text().splitlines():
        hhmmss, name = line.split(maxsplit=1)
        t = datetime.combine(day, datetime.strptime(hhmmss, "%H:%M:%S").time(), timezone.utc).timestamp()
        bounds.append((t, name))
    return bounds


def step_of(t: float, bounds: list[tuple[float, str]]) -> str:
    name = "before first step"
    for start, n in bounds:
        if t >= start:
            name = n
    return name


def write_stages(out, stages, tasks, job_desc, stage_job, bounds) -> dict:
    """One line per stage of 1 s or more; returns per-step totals over all stages."""
    totals = defaultdict(lambda: defaultdict(float))
    out.write("stage | step | start UTC | wall s | tasks | task s median / max | in MB | in rows M | "
              "shuffle write MB | shuffle read MB | spill mem MB | spill disk MB | out MB | gc s | name\n")
    for sid in sorted(stages, key=lambda s: stages[s]["start"]):
        s = stages[sid]
        wall = s["end"] - s["start"]
        durs = tasks.get(sid) or [0]
        step = step_of(s["start"], bounds)
        for k in ("shw_b", "shr_b", "spill_mem", "spill_disk", "in_b", "out_b", "run_ms"):
            totals[step][k] += s.get(k, 0)
        totals[step]["wall_stages"] += wall
        if wall < 1:
            continue
        out.write(f"{sid} | {step} | {datetime.fromtimestamp(s['start'], timezone.utc):%H:%M:%S} | {wall:,.1f} | "
                  f"{s['tasks']} | {statistics.median(durs):.1f} / {max(durs):.1f} | {mb(s.get('in_b', 0))} | "
                  f"{s.get('in_r', 0) / 1e6:,.1f} | {mb(s.get('shw_b', 0))} | {mb(s.get('shr_b', 0))} | "
                  f"{mb(s.get('spill_mem', 0))} | {mb(s.get('spill_disk', 0))} | {mb(s.get('out_b', 0))} | "
                  f"{s.get('gc_ms', 0) / 1000:,.1f} | {s['name'][:70]} | job: {job_desc.get(stage_job.get(sid), '')[:60]}\n")
    return totals


def write_totals(out, totals) -> None:
    out.write("\nper step: sum of stage wall s (stages can overlap) | executor run s | input MB | "
              "shuffle write MB | shuffle read MB | spill mem MB | spill disk MB | output MB\n")
    for step, t in totals.items():
        out.write(f"{step} | {t['wall_stages']:,.0f} | {t['run_ms'] / 1000:,.0f} | {mb(t['in_b'])} | {mb(t['shw_b'])} | "
                  f"{mb(t['shr_b'])} | {mb(t['spill_mem'])} | {mb(t['spill_disk'])} | {mb(t['out_b'])}\n")


def main() -> int:
    stages, tasks, job_desc, stage_job, day = read_log(Path(sys.argv[1]))
    bounds = read_bounds(Path(sys.argv[2]), day)
    totals = write_stages(sys.stdout, stages, tasks, job_desc, stage_job, bounds)
    write_totals(sys.stdout, totals)
    return 0


if __name__ == "__main__":
    sys.exit(main())
