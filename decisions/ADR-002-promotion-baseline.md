# ADR-002: Each promotion is compared with the median of its 4 most recent clean same-weekday windows, in its own category

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** the data engineer. The student approved the comparison rule (D2) on 2026-12-15. On 2026-12-16 the student approved counting by category in the window, the 8-week search with a recorded count, and the per-window audit table. The edge-of-window clock was decided on 2026-12-16 and reported to the student.

## Context

The brief asks for each promotion's numbers "compared with the same window on comparable ordinary days, so the lift is visible, not assumed" (`context/lab_brief.md`, line 22). "Comparable ordinary days" is not defined. The choice moves every lift, so it must be stated and defended. What the history offers (`evidence/phase3_step5_inputs_history.txt`):
- 74 promotions: 72 two-hour flash sales and 2 Black Fridays (whole days, 2024-11-29 and 2025-11-28, category ALL).
- Every window starts on the hour, and no window crosses midnight. No two promotions fall on the same day.
- Each flash sale targets one of the 4 product categories. Every coded line is in its promotion's category (`other_category` 0).
- The business grew from about 2,600 to about 4,000 orders a day over two years.
- Two days are broken: the platform outage of 2025-07-12 and 2025-07-13 (F-06).

## Decision

**What a window counts.** For a promotion window and for each of its comparison windows, the same measures are counted:
- views, cart adds and purchases: events whose product is in the promotion's category;
- orders and net revenue: order lines in that category, under ADR-001's revenue rule.

A Black Friday (category ALL) counts every category. A window is `[start, end)`, and membership goes by event time: `event_ts` for events, and the corrected `order_ts` (the purchase event time, F-02) for order lines.

**Which windows compare.** For each promotion, take the same clock window 1 to 8 weeks earlier, so the weekday and hours are the same. Skip a candidate day, recording the reason, when:
- `BEFORE_HISTORY`: it is before 2024-10-01;
- `LOW_TRAFFIC`: its events are under 50% of the median of the 15 days centred on it, the same rule Phase 1 used to find the outage;
- `OTHER_PROMOTION`: another promotion runs that day, at any hour and in any category;
- `BLACK_FRIDAY_WEEK`: it falls from the Monday before a Black Friday to the Monday after (Cyber Monday), inclusive.

Use the 4 most recent candidates that are not skipped; any later clean candidates are `NOT_NEEDED`. The comparison value of each measure is the median over those windows. The median is exact, and with an even count it is the mean of the middle two. The lift is the promotion's value minus the comparison value, and in percent of the comparison value. The lift is NULL when no comparison window exists or the comparison value is 0.

A Black Friday follows the same rule. Its window is the whole day, so it compares with the 4 most recent clean Fridays, whole day. No special case is needed.

**What is stored.**
- `promo_performance`: one row per promotion, with each measure, its comparison value, the lift and the lift in percent. It also stores how many comparison windows were used, and the discount and revenue on the promotion's own coded lines.
- `promo_windows`: one row per promotion and candidate window, used or skipped with its reason. It stores the day's events and the 15-day median, and the measures of every window used.

## Alternatives considered

### Alternative A: the mean of the previous 4 same-weekday windows, without exclusions

- **How it would work:** take weeks 1 to 4, whatever happened on those days, and average them.
- **Why it is attractive:** simple to explain, and every promotion gets exactly 4 days.
- **Why rejected:**
  - Promotion days are about twice an ordinary day. The highest ratios to the 15-day median are 2.33 and 2.32 (the two Black Fridays), then about 1.99 for flash-sale days. A sale inside another sale's comparison would inflate it.
  - The outage days (ratios 0.001 and 0.002) would deflate it.
  - A mean lets one such day move the result. A median of 4 ignores one odd day entirely.

### Alternative B: whole ordinary days, or the same hours on every ordinary day of the previous 4 weeks

- **How it would work:** compare with all days, not just the same weekday.
- **Why it is attractive:** more days, so less noise.
- **Why rejected:** shopping differs by weekday. Promotions run on all seven days (Wed 17, Fri 13, Sat 13, Sun 13, Thu 9, Tue 5, Mon 4), so a weekday mix would bias each sale differently. The same-weekday rule is the one `context/promotion_lift.md` names.

### Alternative C: count the promotion's coded lines only

- **How it would work:** orders and revenue = lines carrying the promotion's code.
- **Why it is attractive:** it is exactly what the sale sold at a discount.
- **Why rejected:** ordinary days carry no promotion code, so there would be nothing to compare against and no lift. Coded figures are still stored for the promotion window (`coded_lines`, `coded_net_revenue_ghs`, `coded_discount_ghs`), because the discount given away is Finance's cost.

### Alternative D: the order's recorded time at the window edge

- **How it would work:** decide window membership for order lines by the export's recorded time, with the F-02 hour removed, instead of the purchase event time.
- **Why it is attractive:** the shop gave the promotion price by that clock. 1,665 coded lines (984 orders, net GHS 3,208,539.52) have a purchase event less than 1 minute before their window starts, but a recorded time inside it. Event time leaves these lines out of their own window (`evidence/phase3_step5_coded_outside_history.txt`).
- **Why rejected:**
  - Views, cart adds and purchases can only be timed by event time. Mixing clocks would put an order and its own purchase event in different windows.
  - F-02 chose the purchase event as the one time base.
  - The comparison windows use the same clock, so the same seconds-early effect applies at their edges `[med]`.
  - The effect is about 23 lines per flash sale. It is shown per promotion as `coded_lines_outside_window`, so it stays visible.

### Alternative E: look forward when the past has no clean windows

- **How it would work:** for the first promotions, use the same weekday after the sale.
- **Why it is attractive:** FS2410A and FS2410B would get a lift instead of NULL.
- **Why rejected:** the weeks after a sale may dip, because shoppers bought early during it. Mixing earlier and later comparisons would make lifts differ in kind. Two promotions show no lift and FS2410C uses 2 windows; the table says so in `baseline_windows`.

## Consequences

- **What this buys:** every lift rests on comparison windows that Adwoa can list in SQL, each with the reason it was used or skipped.
  - 71 promotions find 4 clean windows within 4 to 7 weeks.
  - FS2410C has 2, and FS2410A and FS2410B have none, because the history starts on 2024-10-01. Their lift is NULL.
  - These counts come from the input check, before the low-traffic rule. The build recounts them in `promo_windows`.
- **What this costs:**
  - **Growth:** at about 1.8% a month (2,600 to 4,000 orders a day over 24 months), the comparison sits about 2.5 weeks back on average. It therefore understates an ordinary day by about 1%, and each lift is about 1% of the comparison value too high `[med]`. It is not adjusted.
  - **Christmas:** Christmas Day 2025 (ratio 0.71) is above the 50% line, so it can serve as a comparison day. The median of 4 limits its weight.
- **What it costs the client if I am wrong:**
  - If shoppers hold back purchases in the week before a sale, the comparison is low and the lift too high. The post-sale dip is not measured (pull-forward, `context/promotion_lift.md`).
  - If a 75% low-traffic line were right instead of 50%, two more days would be skipped: 2025-11-30 (already in Black Friday week) and 2025-12-25.
  - Which lifts change is visible in `promo_windows`. Each day used is listed with its ratio to the 15-day median.
- **What would make me revisit this:**
  - A calendar of public holidays or marketing campaigns outside the promotion list.
  - Evidence of pre-sale waiting.
  - Promotions that start off the hour or cross midnight. The job stops on a window that crosses midnight, because the day rules assume one day per window.

## What this survives

- **New promotions:** the rules are data-driven. A new Black Friday is found by its whole-day window, not by name.
- **The 3× volume:** the windows are a few hundred rows. The cost is one pass over events and order lines.
- **A changed rule:** the skip reasons and the median live in one module (`work/jobs/steps/promo_windows.py`), each with a crafted test.
- **Module 5B:** both tables carry the snapshot ids of the events and order lines they were computed from.
