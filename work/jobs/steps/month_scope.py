"""What a single-month reprocess reads and writes (PHASES.md step 6, decisions 6.1-6.5).

Month M = [M start, next month start), UTC, by the corrected business time (event_ts, order_ts).

Read set (6.3, 6.4):
  * old clickstream: folders year=/month= of M and M+1. Old events are filed at most one month
    folder late (work/reports/profile_history.json, folder_lag: 158,061 events one month late).
  * new clickstream: ingest_date folders from M's first day to M's last day + LATE_DAYS,
    inclusive (folder_lag: 124 events 7 days late, none later). Both copies of every F-05 repeat
    lie inside this set, so the kept copy is the one a full rebuild keeps.
  * order exports: all 25, filtered on the raw order time to [M start - 2 min, M end + 62 min):
    every line whose corrected time can be in M (unshifted lines are within TOLERANCE of their
    purchase event, shifted app lines SHIFT +- TOLERANCE after it; lines without a purchase event
    keep the raw time or raw - 1 h). All copies of a line share the raw time (F-01: only status
    differs), so all are read and the newest export wins as in a full rebuild.
  * purchase times: curated events in [raw range start - SHIFT - TOLERANCE - MARGIN,
    raw range end + TOLERANCE + MARGIN), which holds the earliest purchase event of every line
    in the raw range (the gap rules bound it by SHIFT + TOLERANCE); MARGIN is spare.

Limits, caught only by a full rebuild (its reconciliation reads every file):
  * an event filed later than the read set (> 1 month folder or > LATE_DAYS late);
  * a line whose purchase event lies outside the purchase range: a full rebuild stops on its
    unexplained gap (3.6), a month run would see no event and apply the no-event rules (3.7);
  * a raw row with a NULL time (event_ts or order_ts): a full rebuild rejects it as INVALID_VALUE,
    a month run never selects it (0 such rows in the profile).
A month run that would end with fewer rows than the month has stops before writing
(common/lake.require_no_shrink, decision 6.12), so a missed row shows up as a stop, not a loss.
"""

import re
from datetime import date, datetime, timedelta

import config
from steps.load_order_lines import SHIFT_SECONDS, TOLERANCE_SECONDS

LATE_DAYS = 7                    # new platform: max folder lag in days (profile_history.json, folder_lag)
OLD_LATE_MONTHS = 1              # old platform: max folder lag in month folders (same source)
MARGIN_SECONDS = 300             # spare on the purchase-time range, beyond what the gap rules need
MONTH_FORMAT = re.compile(r"\d{4}-(0[1-9]|1[0-2])")   # used with fullmatch: no trailing newline


class MonthError(ValueError):
    """--month is not a yyyy-MM month inside the history."""


def first_day(month: str) -> date:
    return date(int(month[:4]), int(month[5:7]), 1)


def next_month(day: date) -> date:
    return date(day.year + day.month // 12, day.month % 12 + 1, 1)


def validate(month: str) -> str:
    """The month, if it is yyyy-MM and inside [HISTORY_START, HISTORY_END_EXCLUSIVE)."""
    if not MONTH_FORMAT.fullmatch(month or ""):
        raise MonthError(f"--month {month!r} is not yyyy-MM")
    start = first_day(month)
    if not (date.fromisoformat(config.HISTORY_START) <= start < date.fromisoformat(config.HISTORY_END_EXCLUSIVE)):
        raise MonthError(f"--month {month} is outside the history "
                         f"[{config.HISTORY_START}, {config.HISTORY_END_EXCLUSIVE})")
    return month


def bounds(month: str) -> tuple[datetime, datetime]:
    """[start, end) of the month as naive UTC datetimes."""
    start = first_day(month)
    end = next_month(start)
    return datetime(start.year, start.month, 1), datetime(end.year, end.month, 1)


def order_raw_range(month: str) -> tuple[datetime, datetime]:
    """[start, end) on the raw order time that holds every line whose corrected time is in M (6.4)."""
    start, end = bounds(month)
    return (start - timedelta(seconds=TOLERANCE_SECONDS),
            end + timedelta(seconds=SHIFT_SECONDS + TOLERANCE_SECONDS))


def purchase_range(month: str) -> tuple[datetime, datetime]:
    """[start, end) on event_ts that holds the earliest purchase event of every line in the raw range."""
    low, high = order_raw_range(month)
    return (low - timedelta(seconds=SHIFT_SECONDS + TOLERANCE_SECONDS + MARGIN_SECONDS),
            high + timedelta(seconds=TOLERANCE_SECONDS + MARGIN_SECONDS))


def landing_range(month: str) -> tuple[datetime, datetime]:
    """[M-1 start, M+2 start): event times the read set's files can hold inside the history.

    Folder M holds late events of M-1 (old platform), and folder M+1 and the late new folders
    hold events of M+1; the month reconciliation looks for the read set's rows there.
    """
    start, end = bounds(month)
    before = start - timedelta(days=1)
    after = next_month(end.date())
    return datetime(before.year, before.month, 1), datetime(after.year, after.month, 1)


def in_read_set(rel: str, month: str) -> bool:
    """True when a raw path (relative to the dataset) is read by the run for this month.

    Paths that are not clickstream folders (orders, reference, corrections, unknown files) are
    always in, so the gate still checks every order export and still refuses a stray file.
    """
    start = first_day(month)
    old = re.match(r"clickstream/year=(\d{4})/month=(\d{2})/", rel)
    if old:
        folder, day = date(int(old.group(1)), int(old.group(2)), 1), start
        months = [day]
        for _ in range(OLD_LATE_MONTHS):
            day = next_month(day)
            months.append(day)
        return folder in months
    new = re.match(r"clickstream/ingest_date=(\d{4}-\d{2}-\d{2})/", rel)
    if new:
        last_day = next_month(start) - timedelta(days=1)
        return start <= date.fromisoformat(new.group(1)) <= last_day + timedelta(days=LATE_DAYS)
    return True
