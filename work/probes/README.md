# Probes

One-off investigations, each run to answer one question before a design change. They are not checks:
`work/run/tests.sh` never runs them, and no job imports them. They are kept so a reader can rerun how a
cited figure was produced.

| Probe | Question | Run output |
|---|---|---|
| `probe_dedupe_precondition.py` | Do copies of an `event_id` ever differ in a business column? (redesign STEP 3) | `evidence/step3_precondition_dev.txt`, `evidence/step3_precondition_history.txt` |
| `probe_row_identity.py` | Redesign probes P2 and P3: is `_metadata.row_index` a stable row identity, and does the new duplicate tie-break keep the same raw rows as the old one? | `evidence/redesign_probes_p2_p3.txt` |
| `probe_write_floor.py` | Redesign probe P1: the cost of writing the events table on its own (writes `lake.scratch` only) | `evidence/probe_p1_write_floor.log`, `evidence/probe_p1_write_floor_stages.txt` |
| `probe_two_spec_compaction.py` | Why maintenance rewrote single-file old months once a table had two partition specs | `evidence/phase7_two_spec_compaction_probe.txt`, `evidence/phase7_two_spec_compaction_probe_after_fix.txt` |

They moved here from `work/tests/` on 2026-12-19 (7.p14), so the tests folder holds only checks.
Evidence files written before then name the old path `work/tests/probe_*.py`; the code is unchanged
apart from how each probe finds `work/jobs` (through `work/tests/jobs_path.py`).

They report with `print()`, not the project logger, because their printed output is what was saved as the
evidence file; changing that would break the link. The quality check reports this as PY02 here (in
`work/tests/` it was allowed), and it is accepted on purpose, as for `work/jobs/adhoc/`.
