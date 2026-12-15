# Initial hypotheses: things to check, not facts

Written before seeing any data, from the brief alone. Every item is `[guess]` until the `profile-exports` skill confirms or rules it out. Move confirmed items into `data_findings.md` as findings, and ruled-out items into "Looked wrong, is not wrong".

## Likely problems in the exports

| # | Hypothesis | Why I suspect it | How to check |
|---|---|---|---|
| H1 | The mid-2025 platform move changed something: event names, ID formats, timestamp format or **time zone**, column names or types | The brief names it, and that's a classic trap | Profile each column before and after the cut-over date; compare distinct values, formats and hourly distributions |
| H2 | Duplicate rows in events and/or order lines (re-exports, overlapping files) | The brief requires a duplicates ADR | Count by candidate business key; compare full-row duplicates against key-only duplicates |
| H3 | Finance corrections are keyed oddly: by order and line, some lines corrected twice, some pointing at lines that don't exist | "Corrections applied, with before and after" | Anti join corrections → order lines; count corrections per key |
| H4 | Discount and net revenue are inconsistent (net > gross, negative prices, discount outside the promo window) | "Revenue net of discount" is the contested number | Range and consistency checks per line |
| H5 | Promotion calendar overlaps, wrong time zone, or windows that don't match the traffic spikes | The lift depends on the windows | Plot events per 15 min around each window |
| H6 | Events with no matching product, or orders with no matching events | Joins change row counts silently | Left anti joins; reconcile |
| H7 | Gaps: days or hours with no events (an export failure, not a quiet day) | Breaks comparable-day baselines | Count per hour across the 730 days |
| H8 | Late or out-of-order records; events after the history end or before it starts | Common in exports | Min/max per file vs. 2024-10-01..2026-09-30 |

## Likely false positives (look wrong, are fine)

- **Traffic spikes** in flash-sale windows and on Black Friday: real behaviour, not bad data.
- **Uneven daily volume growth** (~2,600 → ~4,000 orders/day): the business growing.
- **Viewing without purchasing**: most shoppers don't buy.
- **One order with many lines**, or one product dominating a sale: plausible.
- **Zero-priced or heavily discounted lines** inside a promotion: possibly legitimate.

## Engineering expectations

- **Skew**: flash-sale windows and one big category concentrate the rows, so expect one slow task when grouping by promotion, hour or category.
- **Scale estimate** `[guess]`: ~2.4 M orders over two years, events likely tens of millions to ~150 M rows. One machine with a better-written job may well be enough. **Measure it.**
- **The Pandas failure** is probably memory (loading everything, string/object dtypes, join blow-up), not CPU. Get exit code 137, peak memory and the largest surviving `--scale`.

## Results (settled 2026-12-15 on the full history, cohort_1)

Evidence: `work/reports/profile_history.json`, `work/reports/order_ts_shift_history.json`,
`evidence/phase1_findings_details_history.txt`. Finding IDs refer to `data_findings.md`.

| # | Verdict | What the data showed | Finding |
|---|---|---|---|
| H1 | **Confirmed**, except the time zone | Event names, price column and type, ID formats, `customer_id` type and a new `app_version` all changed at the move. The time zone did not: both platforms peak at 20:00 `[high]`. | F-04, F-09; time zone is a decoy |
| H2 | **Confirmed** | Orders: the Nov 2025 export was delivered twice, 220,811 lines. Events: 429,495 identical repeats in Feb 2026. The old platform has none. `[high]` | F-01, F-05 |
| H3 | **Confirmed** | Keyed by (order_id, line_no). 5 corrections match no order, and 2 lines are corrected twice with the same value. None conflict, and none hit a duplicated line. `[high]` | F-03 |
| H4 | **Ruled out**, apart from F-03 | 0 negative values, 0 discounts larger than the line, 0 discounts without a code. The 13,521 coded lines with no discount are 11,637 FREEGIFT lines plus 1,884 app lines that Finance corrects. `[high]` | F-03; FREEGIFT is a decoy |
| H5 | **Ruled out** on the calendar, **confirmed** on the orders | 74 promotions, 0 overlaps, 0 outside the history. 72 of 72 flash windows see their event peak in the first 2 hours. Orders, though, are shifted out of the windows for app. `[high]` | F-02 |
| H6 | **Ruled out** | 0 products missing from the catalogue, 0 purchase events without an order, 0 orders without a purchase event. `[high]` | none |
| H7 | **Confirmed** (one gap) | A 47-hour outage on 2025-07-12/13. No other missing day in 730. `[high]` | F-06 |
| H8 | **Confirmed** (small) | 583 events fall outside the history. Up to 7 days' late filing on the new platform, and next-month filing on the old one. `[high]` | F-07, F-08 |
