"""Words for the profile report: findings, decoys, hypotheses, open questions.

Headline numbers are passed in from build_profile_report.facts(). Numbers the
profiling JSON does not hold (per-sale counts, for example) are copied from
data_findings.md / CLAIMS.md, so the page and the graded document quote the
same measured values; recheck them there if the data is regenerated. Wording mirrors
data_findings.md (the graded document); this page is the readable view of it.
"""

from report_svg import full


def findings(f: dict) -> list[dict]:
    """Ranked by danger to the promotion decision. `leans` = whose side the error favours."""
    return _decisive(f) + _handled(f)


def _decisive(f: dict) -> list[dict]:
    """F-01..F-03: each would move Nana's answer on its own."""
    return [
        {"id": "F-01", "sev": "critical", "title": "November 2025 orders were exported twice",
         "plain": "The order file for November 2025 arrived a second time on 2026-01-05. "
                  "Read as-is, every November order counts twice.",
         "evidence": f"{full(f['dup_keys'])} lines appear in both files: "
                     f"{full(f['dup_identical'])} identical, {full(f['dup_status'])} differing only "
                     "in status (all pending → delivered / cancelled / returned).",
         "effect": "Black Friday 2025 shows 30,064 lines instead of 15,032. The three November "
                   "flash sales are doubled too.",
         "leans": "Marketing", "rule": "Keep one row per order line: the one from the latest export.",
         "risk": "A future re-export with changed prices would need its own rule (none seen)."},
        {"id": "F-02", "sev": "critical", "title": "App order times are one hour late for 14 months",
         "plain": "From 2025-03-01 to 2026-04-30, the app's order time is 60 minutes after the "
                  "real purchase. A two-hour sale loses the orders from its last hour.",
         "evidence": f"{full(f['shift_in'])} of {full(f['shift_in_total'])} app orders in the range "
                     f"are shifted; {full(f['shift_out_60'])} of {full(f['shift_out_total'])} "
                     "outside it. Web and WhatsApp are never shifted.",
         "effect": f"Flash-sale orders read {full(f['flash_order'])} instead of "
                   f"{full(f['flash_event'])} (−9.8%); app orders −23.5%.",
         "leans": "Finance", "rule": "Use the purchase event's time as the order time; keep the "
                                     "recorded time for audit.",
         "risk": "The cause is unknown. Every order has a purchase event today, so the fix is exact."},
        {"id": "F-03", "sev": "high", "title": "App promotion lines missing their discount",
         "plain": "Finance found app promotion lines saved with no discount and sent a "
                  "correction list.",
         "evidence": f"{full(f['corr_rows'])} corrections: {full(f['corr_matched'])} match a line, "
                     f"{full(f['corr_unmatched'])} match no order, 2 lines are listed twice with the "
                     f"same value. Distinct lines fixed: {full(f['corr_lines'])}.",
         "effect": f"Without them, promotion revenue is overstated by GHS {f['corr_delta']:,.2f}.",
         "leans": "Marketing", "rule": "Apply each correction once, keeping the old value and the "
                                       "reason; reject the 5 orphans and tell Finance.",
         "risk": "The 5 refunds (GHS 1,136.00) point at orders that do not exist."},
    ]


def _handled(f: dict) -> list[dict]:
    """F-04..F-09: distort some numbers; each has a pipeline rule."""
    return [
        {"id": "F-04", "sev": "high", "title": "The platform move renamed events and changed prices",
         "plain": "In July 2025 the website moved to a new system. Page views became 'view', "
                  "cart adds became 'add_to_cart', and prices moved from cedis to pesewas.",
         "evidence": "Old platform: 35.3M events to 2025-07-12. New platform: 72.6M events "
                     "from 2025-07-13. Schemas differ file by file.",
         "effect": "Read naively, 43 of 74 promotions show zero views and prices 100× too high.",
         "leans": "Unclear", "rule": "One schema per platform; map names; store prices in pesewas.",
         "risk": "Low once tested."},
        {"id": "F-05", "sev": "medium", "title": "Repeated events in February 2026",
         "plain": "Some February 2026 clicks were saved in two daily files.",
         "evidence": f"{full(f['ev_dup'])} identical repeats, all February 2026, each in exactly "
                     "2 files.",
         "effect": "Inflates February views and cart adds, for sales and their comparison days.",
         "leans": "Unclear", "rule": "Keep one row per event ID.", "risk": "Low."},
        {"id": "F-06", "sev": "medium", "title": "A 47-hour outage at the switch",
         "plain": "Nothing was recorded for about two days while the platform switched.",
         "evidence": "No events from 2025-07-12 00:35:57 to 2025-07-13 23:16:45. Orders: 36 on "
                     "07-12 (normal ≈ 3,300), 0 on 07-13.",
         "effect": "If used as 'ordinary days', they would make any sale look stronger.",
         "leans": "Marketing", "rule": "Never use these days as comparison days.",
         "risk": "Sales lost in the outage cannot be recovered."},
        {"id": "F-07", "sev": "medium", "title": "Clicks filed days after they happened",
         "plain": "Some clicks land in a folder dated up to 7 days later than the click.",
         "evidence": f"New platform: {full(f['lag_new'])} events (13.3%) filed late; old platform: "
                     f"{full(f['lag_old'])} in the next month's folder.",
         "effect": "None if read by click time. A one-month rerun would miss month-end clicks.",
         "leans": "None", "rule": "Organise by click time; a month rerun reads 7 days past the "
                                  "month.", "risk": "Clicks later than 7 days would be missed."},
        {"id": "F-08", "sev": "low", "title": "A few clicks outside the two years",
         "plain": "A handful of clicks fall just before the start or just after the end.",
         "evidence": f"{full(f['ev_out_old'])} before 2024-10-01, {full(f['ev_out_new'])} after "
                     "2026-09-30. No orders outside.",
         "effect": "None on any promotion.", "leans": "None",
         "rule": "Set aside with reason OUT_OF_HISTORY.", "risk": "None."},
        {"id": "F-09", "sev": "low", "title": "Customer IDs changed format",
         "plain": "Old customer numbers look like 266521; new ones look like C0063988.",
         "evidence": "Integer up to the 2025-07-02 export, text from 2025-08-02.",
         "effect": "None on the promotion table (it does not count customers).",
         "leans": "None", "rule": "Store as text; do not merge the two forms.",
         "risk": "Whether old and new IDs are the same people is unknown."},
    ]


DECOYS = [
    ("Time zone changed at the platform move", "Both platforms peak at 20:00; 72 of 72 flash "
     "sales see their click peak in the first 2 hours. Ghana uses UTC all year."),
    ("FREEGIFT lines priced at 0", "11,637 giveaway lines, no discount, no sale window: they add "
     "0 revenue and are not a promotion."),
    ("Orders from Lagos (≈5%)", "4.86–5.17% in every one of 24 months, on both platforms: a "
     "steady market, not an error."),
    ("Black Friday lasts 24 h, category ALL", "Store-wide by design; peaks in the evening like "
     "any day."),
    ("11M clicks with no customer ID", "Guests browsing; 0 missing on purchases."),
    ("Search clicks with no product or price", "Missing rows equal search rows exactly."),
    ("No app version on 32.8M clicks", "Equals the browser (mobile web + desktop) rows exactly."),
    ("ID lengths change", "Counters passing a digit boundary, once each, in date order."),
    ("Click prices 60–90% of list", "Sale prices shown on the page; only the listed discount "
     "rates occur."),
    ("Volume grows; Decembers are big", "152,021 lines (Oct 2024) to 256,672 (Sep 2026): the "
     "business growing. Both Decembers peak."),
]

HYPOTHESES = [
    ("H1", "Platform move changed things", "Confirmed", "Names, types, IDs changed; time zone did "
     "not."),
    ("H2", "Duplicates", "Confirmed", "Nov 2025 re-export; Feb 2026 repeated clicks."),
    ("H3", "Awkward corrections", "Confirmed", "5 orphans, 2 repeats; no conflicts."),
    ("H4", "Discount inconsistent", "Ruled out", "Only the lines Finance corrects."),
    ("H5", "Promotion windows wrong", "Mixed", "Calendar fine; app order times shifted."),
    ("H6", "Missing products or orders", "Ruled out", "0 unmatched in every direction."),
    ("H7", "Gaps in the data", "Confirmed", "One: the 47-hour outage."),
    ("H8", "Records outside the dates", "Confirmed", "583 clicks; late filing up to 7 days."),
]

UNVERIFIED = [
    "Why app order times were shifted: needs Kloud Kart's app team.",
    "Which orders the 5 complaint refunds mean: needs Finance.",
    "Whether old and new customer IDs are the same people.",
    "Whether cancelled (283,803) and returned (164,964) lines count as revenue: a definition to "
    "decide, not a data fault.",
    "What the 49,388 zero-price clicks are (probably free gifts; not checked).",
    "How much of February's repeats fall inside sale windows (measured in Phase 3).",
    "Shoppers waiting for a sale, which sale caused an order, and profit margin (no cost data).",
]
