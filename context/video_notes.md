# Notes from "How I Use Claude Code as a Data Engineer"

The ideas from the video that apply to this lab, in my own words. These aren't a transcript.

## Working habits

- **CLAUDE.md is the onboarding document**: clear, short, read every session.
- **Repeated tasks become skills**: when a workflow has been done once and refined, ask Claude Code to turn it into a skill (`.claude/skills/<name>/SKILL.md`, plus any scripts).
- **Big results go in an HTML page**: easier to read and review than terminal text.
- **A knowledge layer**: an incident log (YAML) that grows over the project, so a repeated failure is recognised instead of re-investigated. This is the senior engineer's memory, written down.
- **Fan out only with a budget**: say how many agents and how much work before running several in parallel.
- **Review everything**: data work is built on trust, and the engineer makes the final decision.

## Profiling a new source (used in the `profile-exports` skill)

The video profiled a purchasing source with 10 tables, about 88 M rows and 205 columns, from two ERP systems. It found:
- mixed delimiters, two encodings, three date formats, two timestamp conventions (local time before the go-live, UTC after), two decimal separators, five different null tokens, and mixed line endings
- format changes tied to a **system migration date**, which is directly relevant to Kloud Kart's mid-2025 platform move
- IDs with inconsistent padding (`00012345` vs `12345` vs `12345  `), which break joins
- whole-row duplicates caused by each monthly file repeating the previous month, differing only in `updated_at`
- schema drift (renamed and added columns)
- business days with no rows (an extract job that didn't run), versus master data that legitimately never changes
- rows deleted at the source

Takeaway: profile **before** designing, rank the findings, and turn them into a contract and into checks.

## Incidents (used in the `incident-drill` skill)

The workflow: **where** it failed (layer, job, step, table, time, status, error) → **why** (root cause and the triggering event) → **seen before?** (the incident log) → **workaround** to save the day → **fix** options with cost → **future risks** → communications (one note for consumers, one for the source owner) → **log it** → HTML report.

The video's example matches **Drill 2** exactly: the source renamed `status_code` to `status` and added a column. The robust fix was a **schema gate**: compare the incoming columns with the contract before loading; an unlisted change quarantines the file with a message naming the column, and the job stops loudly instead of producing wrong numbers.

## Metadata

Table and column descriptions taken from real sources (data plus documents), left empty when unknown rather than guessed. Here they go into Iceberg `COMMENT`s on the curated tables.

## The toolkit and the big review (optional inspiration)

A generated site with architecture, lineage, call graph, data model, quality matrix and catalogue; and a periodic review covering unused tables and columns, storage by type, and slowest queries. Possible material for the **improvement beyond the brief** (for example, a quality and lineage page for Adwoa and Module 5B).
