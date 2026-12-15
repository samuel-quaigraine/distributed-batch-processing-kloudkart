# Distributed Batch Processing with Spark and Iceberg

---

## Page 1: Spark, Iceberg & Project Context

### Core Concepts
* **Spark** — handles distribution
  * ✓ Parallelism and fault tolerance

### Iceberg Features
* ✓ **ACID**
  * **A**tomicity
  * **C**onsistency
  * **I**solation
  * **D**urability
* ✓ **Schema evolution** — add, rename, drop without rewriting data
* ✓ **Hidden partitioning** — so queries prune partitions automatically and users don't need to know
* ✓ **Time travel and snapshot (versioning system)** — you can query a table as it was at an earlier point or roll back a bad write
* ✓ **Row-level updates and deletes** — which are hard to do on raw Parquet

> ### Sticky Note Summary
> ```text
> Parallelism                 ─┐
> Fault Tolerance              │
> Batch ETL                    ├── Spark
> Streaming machine learning   │
> Ad-hoc analytics            ─┘
> ```
> **Iceberg** is a table format that sits on top of plain data files (usually Parquet) in object storage. It makes files and folders behave like a proper database.

---

### Background & Problem Statement
* **Before:** watches shoppers live
* **Nana Adjei** wants to know what **the last two years of promotions** did.
* Her analyst has a report script, but it dies before an answer comes out.
* ✓ What job needs distributed processing at all, proving the answer with measurements *(leads to Page 2 callout)*

### Key Theoretical Note
* **Serious problem in DPS (Distributed Processing System):**
  * Degradation in throughput, caused by the **saturation effect**.

---

## Page 2: Throughput Scaling & Distributed Processing Architecture

* **Goal:** Double throughput by doubling the number of processors.

### Diagram 1: Throughput vs. Number of Processors (Saturation Effect)

```text
Throughput
  ▲
  │                  / Ideal
  │                /
  │              /
  │            /   .---._
  │          /   .'      '.
  │        /   .'          '. Actual
  │      /   .'              '
  │    /   .'
  │  /   .'
  │/___.'_________________________►
                   No. of processors
```

---

### Diagram 2: Modules to be Processed (DPS Architecture)

```text
modules to be processed
                                      Queue       Processor       Bus
┌────┬────┬─────┬────┐               ┌───┬───┬───┐   ┌────┐      ┌───┐
│ m1 │ m2 │ ... │ mn │               │   │   │   ├───┤ P1 ├──────┤ C │
└────┴────┴─────┴────┘               └───┴───┴───┘   └────┘      │   │
           │                       ↗                             │ O │
           │       /\            /   ┌───┬───┬───┐   ┌────┐      │   │
           └─────►/  \──────────┼───►│   │   │   ├───┤ P2 ├──────┤ M │
                  \ S/           \   └───┴───┴───┘   └────┘      │   │
                   \/              ↘                             │ M │
                                     ┌───┬───┬───┐   ┌────┐      │   │
                                     │   │   │   ├───┤ Pn ├──────┤ S │
                                     └───┴───┴───┘   └────┘      └───┘
```

---

### Key Takeaway *(linked from Page 1)*

```text
  (from Page 1)
        │
        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  leaving behind a curated history that can be corrected, queried        │
│  and trusted after I am gone — on ordinary hardware                     │
└─────────────────────────────────────────────────────────────────────────┘
        │
        ▼
  Very important
```

---

## Page 3: Kloud Kart Data Volume, History & Constraints

Two years of `[store activity]` sit on a shared drive as `[parquet]` `[exports]` that nobody has queried end to end.

### Traffic & Volume Profile
1. **4,000** orders a day.
2. Up from about **2,600** two years ago, and expected to triple within a year (~**12,000** within a year).
3. Several two-hour **flash sales** in a month, plus a **Black Friday** each year. A flash sale brings a large share of a normal day's traffic into its two-hour window.

### Diagram 3: Data History Span

```text
                                       ┌── 730 days
                                       ├── 24 months
History   ( 1/10/2024 ──► 30/09/2026 ) ├── 104 weeks (~ 2 yrs)
                                       └── 2 years
```

* Moved to a new platform **mid-2025** — history spans both platforms.

---

### Section 5B: Live Shopper Activity & Stakeholder Context
* Live shopper pipelines exist and will read what I build.
* Nana has been burned by work before from scratch — doesn't want a curated history *(that isn't trustworthy / maintainable)*.

### Diagram 4: The Memory Bottleneck & Business Conflict

```text
   problem
  ┌────────┐
  │ Memory │
  └───┬────┘
      │
      ▼
Pandas: worked on a few months of data;
full history (730 days) — runs out of memory.


                     ┌──► Marketing — "pays for itself"
    Flash sale ──────┤
                     └──► Finance   — "discount costs more than it brings in"
```

---

## Page 4: Project Deliverables & Mid-Project Requirement Shift

### Deliverables Checklist
* ✓ **A curated, queryable history** of every shopper event and order line:
  * Cleaned and trusted by everyone, that **Adwoa** can query with SQL.
* ✓ **Comparison:**
  * Promotions vs. ordinary days.
  * Views, cart adds, purchases, orders, and revenue net of discount inside its window, compared with ordinary days.
* ✓ **Finance correction list applied:**
  ```text
  Finance correction list applied
                                │
                                ▼
       Ability to show before & after if asked by an auditor
  ```
* ✓ **Performance & Reprocessing Targets:**
  * A full rebuild of the curated history in **under 20 mins** on the lab machine.
  * One month reprocessed in **under 3 mins** without touching the others.
* ✓ **Architectural Recommendation:**
  * A straight answer on whether **Kloud Kart** needs distributed processing for this at today's volume, at triple it, and what a cheaper alternative would have been:

  ```text
  Distributed processing  vs.  Cheaper alternative
                          │
                          ▼
  Today's order volume    vs.  Triple today's order volume
  ```

---

### Mid-Project Scope Change
> Midway through, **Adwoa** shifts focus to recent **90-day daily/category trends**, and **Finance** requires **audit reasons on corrected order lines** — and my job is to support both using existing tables **without reprocessing**.