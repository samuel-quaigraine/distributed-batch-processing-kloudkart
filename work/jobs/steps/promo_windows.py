"""Choose each promotion's comparison windows (ADR-002). Plain Python over small inputs.

Inputs are the promotion calendar (74 rows) and events per day (730 rows), never events or
order lines themselves, so this is not a UDF on the hot path (lab rule 2).

For each promotion, the same clock window 1..WEEKS_BACK weeks earlier is a candidate. A
candidate day is skipped, with the first reason that applies, when it is:
  BEFORE_HISTORY     before the first history day, or before the first day with any event (no data:
                     never a window of zeros; step-5 review, R2)
  LOW_TRAFFIC        under LOW_TRAFFIC_SHARE of the median of the MEDIAN_DAYS days centred on it
                     (the rule Phase 1 used to find the 2025-07-12/13 outage, profiling/helpers.py)
  OTHER_PROMOTION    a day on which a promotion runs, any hour, any category
  BLACK_FRIDAY_WEEK  from the Monday before a whole-day promotion to the Monday after
Of the rest, the WINDOWS_USED most recent are used; older clean ones are NOT_NEEDED.
Edge cases: a day absent from the daily counts has 0 events (so LOW_TRAFFIC); a window must
start and end on a whole minute and lie within one calendar day (a whole-day window ends at
the next midnight, exclusive); a whole-day promotion must be a Friday, because Black Friday week is
counted from it. Any violation stops the run (PromoWindowError).
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta

WEEKS_BACK = 8              # how far back to look for clean windows (decision 3, 2026-12-16)
WINDOWS_USED = 4            # comparison windows per promotion (D2, 2026-12-15)
LOW_TRAFFIC_SHARE = 0.5     # broken-day line, as in Phase 1 (checked: evidence/phase3_step5_inputs_history.txt)
MEDIAN_DAYS = 15            # centred window for the day median (Phase 1 rule)
WHOLE_DAY_MINUTES = 1440    # a whole-day promotion is a Black Friday (ADR-002)
BF_WEEK_DAYS_BEFORE = 4     # Friday - 4 = the Monday before
BF_WEEK_DAYS_AFTER = 3      # Friday + 3 = Cyber Monday
FRIDAY = 4                  # datetime.weekday()


class PromoWindowError(ValueError):
    """A promotion window the day rules cannot handle. Nothing has been written."""


@dataclass(frozen=True)
class Promo:
    promo_code: str
    starts_at: datetime
    ends_at: datetime

    @property
    def whole_day(self) -> bool:
        return (self.ends_at - self.starts_at) == timedelta(minutes=WHOLE_DAY_MINUTES)


def require_supported(promos: list[Promo]) -> None:
    """Stop on a window off a whole minute or spanning two calendar days."""
    for p in promos:
        if any(t.second or t.microsecond for t in (p.starts_at, p.ends_at)):
            raise PromoWindowError(f"{p.promo_code}: window {p.starts_at}..{p.ends_at} not on a whole minute")
        last_instant = p.ends_at - timedelta(microseconds=1)
        if last_instant.date() != p.starts_at.date():
            raise PromoWindowError(f"{p.promo_code}: window {p.starts_at}..{p.ends_at} crosses midnight")
        if p.whole_day and p.starts_at.weekday() != FRIDAY:
            raise PromoWindowError(f"{p.promo_code}: whole-day promotion on {p.starts_at:%A}; Black Friday week "
                                   "is counted from a Friday")


def day_medians(daily: dict[date, int]) -> dict[date, int]:
    """Median events of the MEDIAN_DAYS days centred on each day (upper median), as in Phase 1."""
    first, last = min(daily), max(daily)
    series = [first + timedelta(i) for i in range((last - first).days + 1)]
    half = MEDIAN_DAYS // 2
    out = {}
    for i, day in enumerate(series):
        window = sorted(daily.get(d, 0) for d in series[max(0, i - half): i + half + 1])
        out[day] = window[len(window) // 2]
    return out


def _black_friday_days(promos: list[Promo]) -> set[date]:
    days = set()
    for p in promos:
        if p.whole_day:
            friday = p.starts_at.date()
            days.update(friday + timedelta(d) for d in range(-BF_WEEK_DAYS_BEFORE, BF_WEEK_DAYS_AFTER + 1))
    return days


def _skip_reason(day: date, history_start: date, events: int, median: int,
                 promo_days: set[date], bf_days: set[date]) -> str | None:
    if day < history_start:
        return "BEFORE_HISTORY"
    if events < LOW_TRAFFIC_SHARE * median:
        return "LOW_TRAFFIC"
    if day in promo_days:
        return "OTHER_PROMOTION"
    if day in bf_days:
        return "BLACK_FRIDAY_WEEK"
    return None


def _row(p: Promo, weeks: int, used: bool, reason: str | None, daily: dict, medians: dict) -> dict:
    shift = timedelta(weeks=weeks)
    day = (p.starts_at - shift).date()
    return {"promo_code": p.promo_code, "window_kind": "promotion" if weeks == 0 else "comparison",
            "weeks_before": weeks, "window_start": p.starts_at - shift, "window_end": p.ends_at - shift,
            "used": used, "skip_reason": reason,
            "day_events": daily.get(day, 0) if day in medians else None, "day_median_15d": medians.get(day)}


def choose_windows(promos: list[Promo], daily: dict[date, int], history_start: date) -> list[dict]:
    """One row for each promotion's own window (weeks_before 0) and each of its WEEKS_BACK candidates."""
    require_supported(promos)
    medians = day_medians(daily)
    first_data_day = max(history_start, min(daily))     # earlier days have no data (R2)
    promo_days = {p.starts_at.date() for p in promos}
    bf_days = _black_friday_days(promos)
    rows = []
    for p in promos:
        rows.append(_row(p, 0, True, None, daily, medians))
        taken = 0
        for weeks in range(1, WEEKS_BACK + 1):
            day = (p.starts_at - timedelta(weeks=weeks)).date()
            reason = _skip_reason(day, first_data_day, daily.get(day, 0), medians.get(day, 0),
                                  promo_days, bf_days)
            if reason is None and taken >= WINDOWS_USED:
                reason = "NOT_NEEDED"
            taken += reason is None
            rows.append(_row(p, weeks, reason is None, reason, daily, medians))
    return rows
