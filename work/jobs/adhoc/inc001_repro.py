"""INC-001 read-only repro: which expressions make the MERGE source non-deterministic, and which fix clears it?

Usage: spark-submit inc001_repro.py <dev|history>
Uses EXPLAIN MERGE: the analyser runs (where INVALID_NON_DETERMINISTIC_EXPRESSIONS is raised) but
nothing executes, so nothing is written. Temp views are session-only.
Variants of the MERGE source (order_id, line_no, correct_discount_ghs of the applied corrections):
  A as the module builds it (source_row = monotonically_increasing_id, classified persisted)
  B as A but source_row = lit(0): isolates first()/collect_set in classify()
  C A collected to the driver and rebuilt with createDataFrame (candidate fix)
  D A.localCheckpoint() (candidate fix)
"""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config
from steps import apply_corrections as ac
from pyspark.sql import functions as F

ds = sys.argv[1]; ns = config.namespace(ds); table = f"{ns}.order_lines"
spark = config.spark_session("inc001_repro")
path = str(config.dataset_dir(ds) / "corrections/finance_corrections.csv")
COLS = ac.KEY + ["correct_discount_ghs"]


def seq(s):
    return [s.apply(i) for i in range(s.size())]


def nondeterministic_leaves(df):
    """Expressions that are non-deterministic while all their children are deterministic, with their operator."""
    found, plans = set(), [df._jdf.queryExecution().analyzed()]
    while plans:
        p = plans.pop()
        plans.extend(seq(p.children()))
        exprs = seq(p.expressions())
        while exprs:
            e = exprs.pop()
            kids = seq(e.children())
            exprs.extend(kids)
            if not e.deterministic() and all(k.deterministic() for k in kids):
                found.add((p.nodeName(), e.prettyName()))
    return sorted(found)


def explain_merge(view):
    try:
        plan = spark.sql(f"""EXPLAIN MERGE INTO {table} t USING {view} c
            ON t.order_id = c.order_id AND t.line_no = c.line_no
            WHEN MATCHED THEN UPDATE SET t.discount_ghs = c.correct_discount_ghs""").first()[0]
        # EXPLAIN may print an analysis error into its output instead of raising it
        if "rror" in plan:
            return "FAILS (in EXPLAIN output): " + repr(plan)[:2500]
        return "analysis OK; plan head: " + plan.splitlines()[0][:120]
    except Exception as exc:                       # report the class only; any other error is shown in full
        msg = str(exc)
        return "FAILS: " + (msg.split("]")[0] + "]" if msg.startswith("[") else msg[:300])


def analyse_merge(view):
    """Parse and analyse the MERGE with command execution off (SKIP): the real exception text, no write."""
    jss = spark._jsparkSession
    parsed = jss.sessionState().sqlParser().parsePlan(f"""MERGE INTO {table} t USING {view} c
        ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHEN MATCHED THEN UPDATE SET t.discount_ghs = c.correct_discount_ghs""")
    mode = spark._jvm.org.apache.spark.sql.execution.CommandExecutionMode.SKIP()
    try:
        jss.sessionState().executePlan(parsed, mode).assertAnalyzed()
        return "analysis OK"
    except Exception as exc:                       # Py4JJavaError wrapping the AnalysisException
        java = getattr(exc, "java_exception", None)
        return "FAILS: " + (str(java.getMessage()) if java is not None else str(exc))[:1500].replace("\n", " ")


def applied_from(raw):
    cl = ac.classify(ac.type_corrections(raw), spark.table(table)).persist()
    return cl.where(F.col("_reason").isNull()).select(*COLS)


a = applied_from(ac.read_corrections_raw(spark, path))
b_raw = (spark.read.schema(ac.schemas.CORRECTIONS_RAW).option("header", "true").option("mode", "FAILFAST").csv(path)
         .withColumn("source_file", F.col("_metadata.file_path")).withColumn("source_row", F.lit(0).cast("long")))
b = applied_from(b_raw)
c = spark.createDataFrame(a.collect(), a.schema)
d = a.localCheckpoint()
for name, df in {"A module as is": a, "B source_row=lit(0)": b, "C collect+createDataFrame": c, "D localCheckpoint": d}.items():
    view = "inc001_" + name[0]
    df.createOrReplaceTempView(view)
    print(f"VARIANT {name}: rows={df.count()} | non-deterministic leaves={nondeterministic_leaves(df)} | EXPLAIN MERGE: {explain_merge(view)}")
    print(f"    ANALYSE MERGE {name}: {analyse_merge(view)}")
print("SAME_ROWS A=C", sorted(map(tuple, a.collect())) == sorted(map(tuple, c.collect())),
      "A=D", sorted(map(tuple, a.collect())) == sorted(map(tuple, d.collect())))
spark.stop()
