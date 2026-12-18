# Ad hoc checks

These are one-off, read-only checks.
Each one produced an evidence file that a document cites.
They were written in the git-ignored scratch folder while the work was in progress.
They are kept here, unchanged apart from one added docstring, so a reader can see and rerun how each cited figure was produced.
They are not part of the pipeline, and no job imports them.
They write their results with `print()`, not the project logger, because their printed output was saved as the evidence file; changing them would break that link. The quality check reports this as PY02, and it is accepted here on purpose.

Run any of them inside the Spark container:

```bash
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/adhoc/<script>.py [args]
```

Each script's docstring says what it reads and what it prints.
None of them writes to the lake.
`inc001_repro.py` analyses a MERGE with command execution off, and only explains it.
Most scripts read the history namespace `lake.kk` or the dev namespace `lake.kk_dev` named in their code, at the tables' current state.
A rerun after a later build can therefore print different numbers from the evidence file, which records the state on its date.
