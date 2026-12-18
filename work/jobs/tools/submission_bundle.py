"""Build SUBMISSION_BUNDLE.md from the deliverables only, documents first (run on the host, not in Spark).

    python work/jobs/tools/submission_bundle.py <staging_dir>

Wraps the graded-project-guard build_bundle.py (path below) in three steps:
  1. Stage the tracked files, leaving out the lab's own material (context/, h3lp/), raw run
     outputs (work/reports/, work/logs/) and tool folders. Logs and report JSON that a document
     cites are added back: each cited `.log` is staged as `<name>.log.txt` so the bundle inlines it
     (build_bundle.py treats .log as binary); cited JSON over MAX_JSON_BYTES is left out and named
     in the bundle header instead.
  2. Run build_bundle.py on the staging folder.
  3. Move the measurement report, runbook, post-mortems, incident log and PHASES.md (which
     build_bundle.py would put last, after megabytes of evidence) to just after improvement.md.
     Sections are moved whole, anchor included, and the END marker stays last.
Writes only SUBMISSION_BUNDLE.md in the repo root and the staging folder. Edge case: refuses a
staging folder inside the repo, so a rerun cannot bundle its own staging copy.
"""

import re
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.logs import get_logger  # noqa: E402

log = get_logger("submission_bundle")
BUILD_BUNDLE = Path.home() / ".claude/skills/graded-project-guard/scripts/build_bundle.py"
# The audit logs are left out: they quote to-do comments from git-ignored third-party code (work/.alt-libs)
# and scratch copies, which read as placeholders in the bundle. They stay in evidence/ as files.
LEFT_OUT = re.compile(r"^(SUBMISSION_BUNDLE\.md$|context/|h3lp/|work/reports/|work/logs/|templates_unused/|\.claude/|work/requirements-alt|evidence/phase7_audit_)")
CITING = ["*.md", "decisions/*.md", "postmortems/*.md", "runbooks/*.md", "evidence/spark_ui/*.md"]
CITED = re.compile(r"(?:evidence|work/reports)/[A-Za-z0-9_./-]+\.(?:log|json)")
MAX_JSON_BYTES = 1_000_000
EARLY = ["PIPELINE.md", "runtime_report.md", "runbooks/recovery.md", "postmortems/2026-12-18-drill1-killed-events-write.md",
         "postmortems/2026-12-18-drill2-changed-column.md", "knowledge/incidents.yaml", "PHASES.md"]
END = "\n\n---\n\n*(END OF SUBMISSION BUNDLE)*\n"


def stage(repo: Path, out: Path) -> list[str]:
    """Copy the deliverables and the cited logs/JSON into out; return the cited files left out."""
    tracked = subprocess.run(["git", "ls-files"], cwd=repo, capture_output=True, text=True, check=True).stdout.split()
    for rel in tracked:
        if not LEFT_OUT.match(rel) and (repo / rel).is_file():
            (out / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(repo / rel, out / rel)
    cited = sorted({m for g in CITING for p in repo.glob(g) for m in CITED.findall(p.read_text(encoding="utf-8"))})
    too_big = []
    for rel in cited:
        src = repo / rel
        if not src.is_file() or rel.startswith("evidence/phase7_audit_"):   # audit logs: see LEFT_OUT
            continue
        if rel.endswith(".json") and src.stat().st_size > MAX_JSON_BYTES:
            too_big.append(f"{rel} ({src.stat().st_size:,} bytes)")
            continue
        is_log = rel.endswith(".log")
        dest = out / (rel + ".txt" if is_log else rel)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)
        if is_log:
            (out / rel).unlink(missing_ok=True)   # the tracked .log copied in step 1 would be listed as binary
    return too_big


def reorder(bundle: str) -> str:
    """Move the EARLY sections, anchor included, to just after improvement.md; keep END last."""
    assert bundle.endswith(END), "unexpected bundle ending"
    body = bundle[: -len(END)]
    head, *sections = re.split(r"(?=\n\n---\n\n<a id=\")", body)
    name = lambda s: re.search(r"## FILE: `([^`]+)`", s).group(1)
    moved = [s for e in EARLY for s in sections if name(s) == e]
    rest = [s for s in sections if name(s) not in EARLY]
    cut = next(i for i, s in enumerate(rest) if name(s) == "improvement.md") + 1
    return head + "".join(rest[:cut] + moved + rest[cut:]) + END


def main() -> int:
    repo = Path(__file__).resolve().parents[3]
    out = Path(sys.argv[1]).resolve()
    if repo in out.parents or out == repo:
        raise SystemExit(f"refusing: staging folder {out} is inside the repo")
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    too_big = stage(repo, out)
    target = repo / "SUBMISSION_BUNDLE.md"
    subprocess.run([sys.executable, str(BUILD_BUNDLE), str(out), "--out", str(target)], check=True)
    text = reorder(target.read_text(encoding="utf-8"))
    if too_big:
        note = ("\n\n**Cited but too large to inline (in the repo):** " + "; ".join(f"`{t}`" for t in too_big) + "\n")
        text = text.replace("\n## Contents\n", note + "\n## Contents\n", 1)
    target.write_text(text, encoding="utf-8", newline="\n")
    log.info("bundle %s chars; left out as too large: %s", f"{len(text):,}", too_big or "none")
    return 0


if __name__ == "__main__":
    sys.exit(main())
