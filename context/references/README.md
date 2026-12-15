# Reference index

Search these before answering theory from memory. Each entry says which part of Lab 05A it informs.

## Learning Path (course book): `context/learning_path.txt`

The module's own guide. The chapters that matter most for 05A:

| Topic | Use it for |
|---|---|
| 1 and 1-cont: Why Spark / what the laptop failure proves | Exit code 137; the **three numbers** (peak memory, largest surviving scale, cost on the other engine); fair comparison; what a failure does *not* prove |
| 3: Lazy evaluation | Time actions, not transformations; cold vs. warm runs |
| 5-cont: Why a built-in beats your UDF | The no-UDF rule; built-ins to use instead |
| 6: Joins, aggregations, windows | Window frames for the lift baseline; **reconciliation = left anti join** |
| 7 and 7-cont: Partitioning, shuffle, tuning | The settings and defaults; the measure → hypothesise → change one thing → measure loop |
| 8 and 8-cont: Spark UI, spill, skew | Evidence for every performance claim; fixes for spill and skew |
| 9–11-cont: Folders vs. table formats, Iceberg, evolution, time travel | Atomicity, snapshots, before/after correction, the mid-lab change as metadata operations |
| 18 and 18-cont: ADRs, the "is Spark justified?" ADR | The form; the alternative actually run; the **flip point** |

Spark settings worth knowing (4.1.3 defaults): `spark.sql.shuffle.partitions=200`; AQE on (coalesce on, advisory 64 MB, skew join on with factor 5 and 256 MB threshold); `spark.sql.autoBroadcastJoinThreshold=10MB`; `spark.sql.files.maxPartitionBytes=128MB`.

Iceberg (1.11.0): time travel with `TIMESTAMP AS OF` / `VERSION AS OF` (snapshot id, branch or tag; a snapshot id wins over a same-named tag). Metadata tables: `history`, `snapshots`, `files`, `manifests`, `partitions`, `entries`, `refs`, plus the `all_*` variants. Maintenance: expire snapshots, remove old metadata files, delete orphan files (default retention 3 days; never shorter than the longest running write), compact data files, rewrite manifests. Schema and partition evolution are metadata-only; old and new partition specs coexist.

## Textbooks (relevant chapters only): `context/references/textbooks/`

**Kleppmann, *Designing Data-Intensive Applications* (DDIA)**
- `ddia_ch03_storage.txt`: column-oriented storage, compression, sort order. Informs the **table layout ADR**.
- `ddia_ch04_schema_evolution.txt`: schema evolution, forward and backward compatibility. Informs **Drill 2** and the platform move.
- `ddia_ch06_partitioning.txt`: partitioning by key range vs. hash, skew and hot spots. Informs the **layout and skew ADRs**.
- `ddia_ch07_transactions.txt`: atomicity, isolation, what a reader can see mid-write. Informs **Drill 1**.
- `ddia_ch10_batch_processing.txt`: MapReduce and dataflow engines, sort-merge vs. broadcast joins, skew ("handling skew"), and batch outputs as immutable, re-runnable derived data. Informs the **pipeline design** and the **is Spark justified** argument.

**Garcia-Molina, Ullman and Widom, *Database Systems: The Complete Book* (GUW)**
- `guw_ch15_query_execution.txt`: one-pass, two-pass and sort/hash-based joins and aggregation when data exceeds memory. This is **why Pandas dies** and how an engine survives it.
- `guw_ch16_query_compiler.txt`: logical vs. physical plans, cost-based join ordering. Informs reading Spark plans.
- `guw_ch17_failure_recovery.txt`: logging, undo/redo, checkpoints, recovery. Informs **Drill 1** and the runbook.
- `guw_ch20_distributed_databases.txt`: parallel algorithms on relations, map-reduce, distributed query processing and commit. Informs the **is distributed justified** argument.
- `guw_ch21_data_integration.txt`: integrating sources with different schemas, wrappers and mediators, **entity resolution**. Informs the **platform-move merge** and duplicates.

## Papers: `context/references/papers/`

- `chu_1980_task_allocation.pdf`: **Chu, Holloway, Lan and Efe (1980), *Task Allocation in Distributed Data Processing*** (scanned PDF). The **saturation effect**: throughput rises with processors and then falls, because interprocessor communication grows. Load balancing and communication pull in opposite directions. Spark terms: a shuffle is the communication, skew is the imbalance. Use it in the **is distributed justified** and **skew** ADRs.
- `wu_distributed_systems.pdf/.txt`: **Wu, *Distributed System Design*, ch. 1**. Definitions of distributed vs. parallel vs. networked systems, data partitioning vs. replication, motivations and costs.
- `silva_2023_easybdi.pdf/.txt`: **Silva, Moreira and Costa (2023), *EasyBDI***. Horizontal partitioning across sources (a union of fragments), schema matching and integration, near-real-time analytics without ETL. Relevant to merging pre- and post-migration exports into one entity, and to the reconciliation idea.
- `rumelhart_pdp_framework.pdf`: **Rumelhart, Hinton and McClelland, PDP framework ch. 2** (scanned PDF). Background on parallel distributed processing; least relevant to this lab.

## Other context: `context/`

`lab_brief.md`, `must_dos.md`, `drills_matrix.md`, `my_notes.md` (the student’s handwritten notes), `promotion_lift.md`, `data_hypotheses.md`, `video_notes.md`, `learning_path.txt`. Templates are in `h3lp/` in the project root.
