"""Chart data for the profile report: one entry per chart, in the order of the story.

Each entry is (title, subtitle, chart html, how to read it). Every series is read
from the profiling JSON; nothing is simulated. Drawing is in report_svg.py.
"""

from collections import defaultdict

import report_svg as rs

MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()


def mon(ym: str) -> str:
    return f"{MONTHS[int(ym[5:7]) - 1]} {ym[2:4]}"


def _exports(p: dict) -> tuple:
    ex = p["orders"]["exports"]
    rep = max(p["orders"]["duplicates"]["export_combinations"][0]["exports"])  # the later copy
    c = rs.stacked_columns(
        [mon(e["min_order_ts"][:7]) + ("*" if e["export_date"] == rep else "") for e in ex],
        [("Monthly export", [0 if e["export_date"] == rep else e["rows"] for e in ex]),
         ("Second copy of Nov 2025", [e["rows"] if e["export_date"] == rep else 0 for e in ex])],
        "Order lines per export file", every=2)
    return ("F-01 · One month arrived twice", "Order lines in each monthly export file, labelled by the month of orders "
            f"it holds, in delivery order. * = the file delivered on {rep}.", c,
            f"Each column is one file. The orange column is the same "
            f"{p['orders']['duplicates']['duplicated_keys']:,} lines as the Nov 25 column.")


def _black_friday(p: dict) -> tuple:
    bf = {r["promo_code"]: r["count"] for r in p["orders"]["vocab"]["promo_code"]
          if r["promo_code"]}
    # Exactly half: 15,032 lines in each export (data_findings.md F-01).
    once = bf["BLACKFRI25"] // 2
    c = rs.hbars([("Black Friday 2024", bf["BLACKFRI24"], 0),
                  ("Black Friday 2025, as exported", bf["BLACKFRI25"], 1),
                  ("Black Friday 2025, copy removed", once, 0)],
                 ["Counted once", "Counted twice"], "Black Friday order lines")
    return ("F-01 · What the copy does to Black Friday",
            "Order lines carrying the Black Friday code.", c,
            f"As exported, Black Friday 2025 looks {bf['BLACKFRI25'] / bf['BLACKFRI24']:.1f}× "
            f"Black Friday 2024. Without the copy it is {once / bf['BLACKFRI24']:.1f}×.")


def _app_months(s: dict) -> tuple:
    month = defaultdict(lambda: [0, 0])
    for r in s["app_daily"]:
        month[r["day"][:7]][0] += r["plus_0"]
        month[r["day"][:7]][1] += r["plus_60"]
    ms = sorted(month)
    c = rs.stacked_columns([mon(m) for m in ms],
                           [("Recorded on time", [month[m][0] for m in ms]),
                            ("Recorded one hour late", [month[m][1] for m in ms])],
                           "App orders per month by recording delay", every=2)
    return ("F-02 · App order times: on time, then an hour late, then on time again",
            "App orders per month, by the gap between the purchase click and the recorded "
            "order time.", c,
            "Orange months (Mar 25 to Apr 26) are every app order recorded 60 minutes late. "
            "Blue months are on time. The switch happens at midnight on 1 Mar 2025 and "
            "1 May 2026.")


def _flash_windows(s: dict, f: dict) -> tuple:
    rows = []
    for r in sorted((r for r in s["promo_windows"] if r["promo_type"] == "flash"),
                    key=lambda r: -r["by_event_ts"]):
        rows += [(f"{r['channel']}: real purchase time", r["by_event_ts"], 0),
                 (f"{r['channel']}: recorded order time", r["by_order_ts"], 1)]
    c = rs.hbars(rows, ["Real purchase time", "Recorded order time"], "Flash-sale orders")
    return ("F-02 · What the late times do to flash sales",
            "Orders inside the 72 two-hour flash-sale windows, counted two ways.", c,
            f"Counting by recorded time, app sales lose {f['app_event'] - f['app_order']:,} "
            "orders (−23.5%). Web and WhatsApp barely change.")


def _minutes(p: dict) -> tuple:
    pl = p["followup"]["promo_line_minutes_from_start"]
    inside = [r["count"] if r["minutes_from_start"] < 120 else 0 for r in pl]
    after = [r["count"] if r["minutes_from_start"] >= 120 else 0 for r in pl]
    c = rs.stacked_columns([str(r["minutes_from_start"]) for r in pl],
                           [("Inside the 2-hour window", inside), ("After the window ended", after)],
                           "Promo-coded order lines by minutes after the sale started")
    return ("F-02 · The same problem, seen from the order lines",
            "Flash-sale order lines by minutes after the sale started (15-minute steps).", c,
            "A sale lasts 120 minutes, so nothing should appear after 120. The orange columns "
            "are app lines pushed out by the one-hour delay; the step up at 60 is app lines "
            "from the first hour pushed into the second.")


def _switch(p: dict) -> tuple:
    ov = p["overlap"]["daily"]
    c = rs.stacked_columns([f"{MONTHS[int(r['day'][5:7]) - 1]} {int(r['day'][8:])}" for r in ov],
                           [("Old platform", [r["old"] or 0 for r in ov]),
                            ("New platform", [r["new"] or 0 for r in ov])],
                           "Clicks per day around the platform switch", every=5)
    return ("F-06 · Two days with almost nothing", "Clicks per day, 25 Jun to 9 Aug 2025.", c,
            "The old platform stops on 12 Jul at 00:35; the new one starts late on 13 Jul.")


def _hours(p: dict) -> tuple:
    def share(k):
        # Keyed by hour, so a missing hour plots as 0 instead of shifting the line.
        by_hour = {r["hour"]: r["count"] for r in p[k]["hour_of_day"]}
        total = sum(by_hour.values()) or 1
        return [100 * by_hour.get(h, 0) / total for h in range(24)]
    c = rs.lines([f"{h:02d}" for h in range(24)],
                 [("Old platform", share("click_old")), ("New platform", share("click_new"))],
                 "Share of clicks by hour of day", unit="%", every=2)
    return ("Decoy · No time-zone change at the switch",
            "Share of each platform's clicks in each hour of the day.", c,
            "If the time zone had changed, one line would be shifted sideways. They peak at the "
            "same hour (20:00).")


def _sale_traffic(p: dict) -> tuple:
    cells = p["promo_traffic"]["cells"]
    flash = {c["promo_code"] for c in cells if not c["promo_code"].startswith("BLACKFRI")}
    by_off = defaultdict(int)
    for cell in cells:
        if cell["promo_code"] in flash:
            by_off[cell["hour_offset"]] += cell["count"]
    offs = sorted(by_off)
    avg = {o: round(by_off[o] / len(flash)) for o in offs}
    c = rs.stacked_columns([f"{o:+d}h" for o in offs],
                           [("Ordinary hours", [0 if o in (0, 1) else avg[o] for o in offs]),
                            ("Sale window", [avg[o] if o in (0, 1) else 0 for o in offs])],
                           "Average clicks per hour around a flash sale")
    return ("Decoy · Sale traffic lines up with the calendar",
            f"Average clicks per hour, from 6 hours before to 7 hours after a flash sale's start "
            f"({len(flash)} sales).", c,
            "The jump starts at +0h, exactly when the calendar says the sale starts: the "
            "calendar's times are right.")


def charts(p: dict, s: dict, f: dict) -> list[tuple]:
    """(title, subtitle, chart html, how to read it), in the order of the story."""
    return [_exports(p), _black_friday(p), _app_months(s), _flash_windows(s, f), _minutes(p),
            _switch(p), _hours(p), _sale_traffic(p)]
