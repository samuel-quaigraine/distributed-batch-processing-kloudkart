# Which skills to use, and when

The student has skills installed globally, plus four project skills in this bundle. **The project skills build on the global ones**: run the global skill's method, plus the lab-specific rules in the project skill. Where they disagree, the lab brief and the grading rubric win.

## Always on (they affect grading)

| Skill | Use |
|---|---|
| `graded-project-guard` | Invoke at the start of every session and before finishing any deliverable. Follow it. |
| `quality-standards` | Apply to all code and documents. Follow it. |
| `readonly-guard` | Protect the generator's raw exports: they are evidence and must never be modified, moved or deleted. |
| `token-efficiency` | Keep sessions lean: read what's needed, not whole folders. |

## By phase

| Phase | Global skills | Project skill |
|---|---|---|
| 0 Setup | `docker-patterns` | none |
| 1 Diagnose | `profile`, `migration` (pre/post platform-move differences), `contract` (the expected schema per source → the schema gate), `metadata` (descriptions taken from real sources, never guessed) | `profile-exports` |
| 2 Baseline | `verification-loop` | `measure-run` |
| 3 Build | `python-patterns`, `quality`, `reconcile`, `test-data` (small crafted cases: duplicates, awkward corrections, a renamed column), `python-testing`, `content-hash-cache-pattern` (stable row ids via hashing, if useful) | `reconcile-rows` |
| 4 Measure and tune | `verification-loop`, `impact` (what a change affects downstream) | `measure-run` |
| 5 Change request | `migration`, `impact`, `database-migrations` (apply schema changes as reviewable steps) | `reconcile-rows` |
| 6 Resilience | `incident`, `knowledge-refresh` (keep `knowledge/incidents.yaml` current) | `incident-drill` |
| 7 Write-up | `docs`, `data-product` (shape the curated tables for Adwoa and 5B), `toolkit` (candidate for the improvement), `big-review` (final retrospective check) | none |

## Review before a phase is marked done

`/code-review` or `/python-review` on new or changed jobs; `/verify` against the phase's "done when"; `pr-review` before merging a branch. `github-workflow` for commits and branches (never commit `.env`; never push without being asked).

## Probably not needed here

`cost-review` (no cloud spend), and the `data:*` and `claude-for-nonprofits:*` skills (other contexts).
