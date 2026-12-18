# Spark UI evidence: where it is

The rubric names `evidence/spark_ui/`. Our Spark UI evidence is the Spark **event log** of each timed run: the same per-stage and per-task records the Spark UI and the history server display (stages, input, shuffle read and write, spill to memory and disk, task time spread). The logs are parsed into text, not captured as screenshots, so a reader can check every figure without a running server (`runtime_report.md`, "Caveats").

- **Parser:** `work/jobs/tools/eventlog_stages.py` (per stage: tasks, wall time, input, shuffle read and write, spill to disk, min / median / max task time) and `work/jobs/tools/eventlog_tasks.py` (per-task spread, for skew, ADR-006).
- **Replaying the same logs in the UI:** `docker compose --profile history up -d spark-history`, then http://localhost:18080 (README, step 4).

| Question | Evidence file (stages per run) | Used in |
|---|---|---|
| Why the untuned build is slow (1×, 3×, one month) | `evidence/phase4_why_slow_rebuild_523e3555_stages.txt`, `evidence/phase4_why_slow_rebuild_3x_108ccf3a_stages.txt`, `evidence/phase4_why_slow_month_history_2026-03_stages.txt` | runtime_report.md, "Why the Spark build is slow" |
| Tuning fixes, before and after | `evidence/phase4_fix1_ab_stages_p3_old.txt`, `evidence/phase4_fix1_ab_stages_p3_new.txt`, `evidence/phase4_fix2a_dev_stages_old.txt`, `evidence/phase4_fix2a_dev_stages_new.txt`, `evidence/phase4_fix3_dev_stages_old.txt`, `evidence/phase4_fix3_dev_stages_new.txt`, `evidence/phase4_fix4_dev_stages_old.txt`, `evidence/phase4_fix4_dev_stages_new.txt`, `evidence/phase4_fix3b_window_stages_month_2026-03.txt` | runtime_report.md, "Before / after" |
| First final series (tuned) and its task spread | `evidence/final_rebuild_history_run2_stages.txt`, `evidence/final_month_history_2026-03_run2_stages.txt`, `evidence/final_rebuild_history_run2_tasks.txt` | runtime_report.md, "Final timed series"; ADR-006 |
| Redesign gates | `evidence/gate1_rebuild_history_run2_stages.txt`, `evidence/gate2_rebuild_history_run1_stages.txt`, `evidence/gate3_rebuild_history_run2_stages.txt`, `evidence/gate4_rebuild_history_run1_stages.txt`, `evidence/gate4_rebuild_history_run2_stages.txt`, `evidence/gate4_rebuild_history_run3_stages.txt` | runtime_report.md, "Redesign of the events step" |
| Final redesign series (the submitted figures) | `evidence/final2_rebuild_history_run1_stages.txt`, `evidence/final2_rebuild_history_run2_stages.txt`, `evidence/final2_rebuild_history_run3_stages.txt`, `evidence/final2_month_history_2026-03_run1_stages.txt`, `evidence/final2_month_history_2026-03_run2_stages.txt`, `evidence/final2_month_history_2026-03_run3_stages.txt` | runtime_report.md; ADR-006 |
| Drill 1: what was in flight when the job was killed | `evidence/drill1_dev_killed_run_stages.txt` | postmortems/2026-12-18-drill1-killed-events-write.md |
