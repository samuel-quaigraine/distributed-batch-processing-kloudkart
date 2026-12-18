"""Read-only checks of the step 6-7 review fixes (2026-12-16). Writes nothing to the lake."""
import sys
sys.path.insert(0, "/home/jovyan/work/jobs")
import config  # noqa: E402
from common.lake import MonthShrinkError, require_no_shrink  # noqa: E402
from steps import month_scope as ms  # noqa: E402

fails = []
for bad in ("2026-03\n", " 2026-03", "2026-03 "):
    try:
        ms.validate(bad); fails.append(f"validate accepted {bad!r}")
    except ms.MonthError:
        print("REFUSED", repr(bad))
print("ACCEPTED", ms.validate("2026-03"))
spark = config.spark_session("review_fix_check")
try:
    t, b = "lake.kk_dev.events", ms.bounds("2026-03")
    n = require_no_shrink(spark, t, "event_ts", *b, 10**9, False)
    print("EQUAL_OR_MORE passes, month rows", n)
    for allow in (False, True):
        try:
            require_no_shrink(spark, t, "event_ts", *b, n - 1, allow)
            print("SHRINK allowed with allow=%s" % allow)
            fails += [] if allow else ["shrink not refused"]
        except MonthShrinkError as exc:
            print("SHRINK refused:", str(exc)[:110])
            fails += ["shrink refused despite allow"] if allow else []
finally:
    spark.stop()
print("PASS" if not fails else fails)
sys.exit(1 if fails else 0)
