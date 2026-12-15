# Kloud Kart Lab 05A: Claude Code starter bundle

Context and skills for working on Lab 05A in Claude Code.

## How to use

1. Unzip into the root of your 05A project (the folder with `docker-compose.yml`, `generate_history.py`, `analyst_promo_report.py`). If you keep code in `./work`, the bundle can sit at the project root beside it.
2. Open the folder in VS Code with the Claude Code extension, or run `claude` in it.
3. Claude Code reads `CLAUDE.md` automatically. The skills in `.claude/skills/` are available as `/profile-exports`, `/reconcile-rows`, `/measure-run` and `/incident-drill`. They build on your global skills; see `context/skills_map.md`.
4. Add `.env` to `.gitignore` before the first commit. Never commit it.

## What's inside

| Path | What it is |
|---|---|
| `PHASES.md` | The eight phases of the lab, each with a finish line and a status |
| `CLAUDE.md` | Onboarding: client, question, hard rules, targets, deliverables, how to work |
| `context/` | Lab brief, must-dos, drills, grading rubric, skills map, conventions, your notes, the Learning Path text, promotion-lift explainer, data hypotheses, video notes |
| `context/references/` | Relevant textbook chapters (DDIA ch. 3, 4, 6, 7, 10; Garcia-Molina/Ullman/Widom ch. 15, 16, 17, 20, 21), the four papers, and an index mapping them to the lab |
| `.claude/skills/` | `profile-exports`, `reconcile-rows`, `measure-run`, `incident-drill` (they build on your global skills) |
| `knowledge/incidents.yaml` | The incident log (empty, with its schema) |

## Suggested first session

1. Bring the stack up and generate a small dev copy (`--scale`) for your cohort.
2. `/profile-exports` the dev copy, then the full history.
3. Run Adwoa's script in the 2 GB container with `/measure-run` (the three numbers).
4. Write your dated "does this need Spark?" guess (Learning Path, Before the first topic), then design the curated tables.
