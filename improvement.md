# Improvement beyond the brief: does each promotion's gain survive outside its two hours?

**Built:** table `lake.kk.promo_net_effect`, one row per promotion, with a `COMMENT` on every column, for Adwoa and Module 5B.
- Job `work/jobs/build_promo_net_effect.py --dataset history [--dry-run]`.
- Rules in `work/jobs/steps/promo_net_effect.py`, table definition in `work/jobs/ddl/promo_net_effect.sql`.
- Test written first: `work/tests/check_promo_net_effect.py`. It fails before the code exists (`evidence/phase7_net_effect_tests_before.txt`) and passes after (`evidence/phase7_net_effect_tests_after.txt`).
- Decisions 7.i1–7.i3 in `PHASES.md`; assumption A12 in `ASSUMPTIONS.md`.
- All figures below come from the history, at 4 CPU / 6 GB: run `evidence/phase7_net_effect_history_run.log`, dry run `evidence/phase7_net_effect_dry_run_history.txt`, rows in `work/reports/promo_net_effect_history.json`.

## The problem it solves

The brief's lift compares each promotion's window, two hours for a flash sale, with the same hours on comparable ordinary days. On that measure every promotion wins: 72 of 72 with a comparison earned more after discounts than their ordinary windows (`evidence/phase7_promo_answer_history.txt`).

The lift cannot answer Finance's strongest objection, which is about the days around the window:
- Shoppers who know a sale is coming may wait for it, so the day before falls.
- Shoppers who stock up in the sale may buy less in the days after.

In both cases the window's gain is **moved** from other days, not **added**. A 2-hour comparison cannot see that.

A second gap: the lift is revenue, not profit. Net revenue already has the discount taken off, but a sale that doubles revenue at a thin margin can still lose money. The history holds no cost data (`data_findings.md`, "Could not verify"). So the useful number is the **margin a promotion needs in order to pay**, which Nana can hold against the margins Finance knows.

A first version of this improvement tested each lift against ordinary week-to-week variation. That test was measured and then dropped (decision 7.i1). Even the weakest promotion had 1.96 times the best ordinary window it was compared with (`evidence/phase7_noise_probe_history.txt`), so the test would have marked all 72 as real and told Nana nothing new.

## What I built

For each promotion, and for each comparison window the lift already used, the job takes a **5-day span** around the window's calendar day:

| Period | Days |
|---|---|
| Day before | the day before the sale day |
| Sale day | the whole sale day (it contains the window) |
| 3 days after | the three days after |
| 5 days | all of the above |

Per period, it computes the category's net revenue, discount and sales before discount, counting delivered and pending lines by order day (ADR-001). The comparison value is the median over the comparison spans (as ADR-002 uses the median). The lift is the promotion's value minus that median.

Two figures are derived from the 5-day totals:
- `kept_pct`: the 5-day gain as a percent of the 2-hour gain. 100 means none of the gain was borrowed from the days around.
- `break_even_margin_pct`: extra discount ÷ extra sales before discount. If the cost of goods is a fixed share of list price (A12), the promotion added profit when the gross margin on its goods is above this figure.

A comparison span is dropped when a day is outside the history or holds another promotion of the same category or a store-wide one (decision 7.i2). Each promotion's own span gets a `span_status`:

| Status | Promotions | Meaning |
|---|---|---|
| OK | 67 | lifts, kept share and break-even filled |
| OTHER_PROMOTION_NEAR | 5 | FS2502B, FS2602A, FS2604A/B/C: another promotion of the same category within its span, so its days can't be credited to one sale |
| NO_COMPARISON | 2 | FS2410A, FS2410B: first weeks of the history, no clean comparison span |

**Checks before every write** (the job stops otherwise):
- exactly one row per promotion (74);
- no sale day holds less net revenue than its own window in `promo_performance`, since the window lies inside the day.

The table is replaced whole in one commit, so a rerun is safe. It reads the `order_lines` snapshot that `promo_windows` was computed from, so both tables describe the same data.

**Worked example 1, FS2603A (Fashion, 2026-03-17), the sale Finance's corrections touched:**

| | Promotion | Median of 4 comparison spans | Gain |
|---|---|---|---|
| Day before | 698,441.11 | 694,686.04 | +3,755.07 |
| Sale day | 3,028,648.97 | 824,501.45 | +2,204,147.52 |
| 3 days after | 2,519,980.25 | 2,422,126.39 | +97,853.86 |
| 5 days | 6,247,070.33 | 3,947,106.25 | **+2,299,964.08** |

- The 2-hour gain was GHS 2,175,218.03, so the 5 days kept **105.7%** of it: nothing was borrowed from the days around.
- Break-even: extra discount 613,486.30 − 0 = 613,486.30, divided by extra sales 6,860,556.63 − 3,947,106.25 = 2,913,450.38, gives **21.1%**. If Fashion's gross margin is above 21%, this sale added profit.

**Worked example 2, FS2512C (Appliances, 2025-12-30):**
- The 2-hour gain was +GHS 6,713,485.10, and the sale day +GHS 6,299,015.32.
- But the day before was −GHS 2,086,646.08 and the 3 days after −GHS 5,683,894.26 against the comparison spans.
- So the 5 days came out −GHS 972,437.90: **kept −14.5%**. There were no extra sales over the 5 days, so it could not pay at any margin.
- The comparison spans are the weeks before, in the December peak, and the 3 days after are New Year. Part of this "loss" is the calendar, not the sale. That's decision 7.i3, `[med]`.

## What it is worth to Nana

The figures are for the 67 promotions with status OK.

- **Finance's pull-forward objection, answered with numbers.** Over the 5 days, the promotions kept **101.8%** of their 2-hour gain in total: GHS 416,376,004.52 against GHS 408,933,741.67. Taken together, the gain is added, not moved.
  - The exception is **Appliances**. The 3 days after its sales were GHS 16,939,304.47 below ordinary days, and it kept 94.7% of its window gain. Shoppers buying appliances do bring purchases forward, a little.
- **A budget line Nana can act on.** Half the promotions pay if the margin on their goods is above **20%**: the median break-even is 19.95%, with 32 of the 67 at or under 20%. 61 of the 67 pay above 42%.
- **Six promotions look weak.** Three had no extra sales over the 5 days: FS2501A, FS2512C, FS2601A. Three need margins of 66.3%, 99.1% and 723.6%: FS2502A, FS2504A, FS2506A.
  - The first three sit around the year end, where the comparison may be unfair.
  - The other three are **Phones and Accessories** sales in early 2025, each followed by a fall in the days after.
  - Together they gave GHS 3,212,167.61 of discount over their 5 days, 3.1% of the 67 promotions' GHS 103,013,050.35.
  - These are the six to question first when the budget is cut.
- **For Adwoa and Module 5B:** a table with a `COMMENT` on every column, which turns "is it profit?" into one join once Finance supplies a margin per category:

  ```sql
  SELECT promo_code, category, break_even_margin_pct
  FROM lake.kk.promo_net_effect
  WHERE span_status = 'OK'
  ORDER BY break_even_margin_pct DESC NULLS FIRST;
  ```

## What it cost

- **Build:** about 1.5 hours: test first, code, table definition, dry run, review.
- **Code:** about 270 lines (step 188, job 83), plus the 100-line test.
- **Run:** 27.3 s on the history at 4 CPU / 6 GB in the dry run, reading only curated tables. It doesn't touch the raw exports or any existing table. It adds one table of 74 rows.
- **Limits, stated in the table comments:**
  - The break-even rests on A12: cost is a fixed share of list price, with no cost data to test it.
  - Seasonality isn't adjusted (7.i3).
  - A 5-day span can't see effects longer than 3 days, such as a customer who would have bought next month.
  - A day's revenue in a category varies a lot from week to week: comparison spans of one promotion differ by a median 95% of their median on the 2-hour windows (`evidence/phase7_noise_probe_history.txt`). So a single promotion's 5-day figure is a lead to check, not a verdict. The totals across 67 promotions are firmer.
