# ADR-001: Net revenue counts delivered and pending lines, and leaves out cancelled and returned lines

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** the data engineer. The student approved the rule (D1) on 2026-12-15, and approved how `pending` counts on 2026-12-16.

## Context

The brief asks for "revenue net of discount" per promotion (`context/lab_brief.md`, line 22). It does not say which order lines count as revenue. Each line carries one of four statuses from the newest export that holds it (F-01): delivered, pending, cancelled or returned.

The analyst script leaves out cancelled lines and counts the rest, returns included (`analyst_promo_report.py`, `orders["status"] != "cancelled"`). Revenue net of discount for one line is `quantity × unit_price_ghs − discount_ghs`, as in that script, and after Finance's corrections (F-03).

Status shares over all 5,089,479 curated lines after the corrections (`evidence/phase3_step5_inputs_history.txt`, `STATUS_SHARE`):

| Status | Lines | Share | Net, GHS |
|---|---|---|---|
| delivered | 4,104,608 | 80.65% | 5,123,983,770.54 |
| pending | 554,092 | 10.89% | 698,419,786.24 |
| cancelled | 272,342 | 5.35% | 350,866,649.98 |
| returned | 158,437 | 3.11% | 185,621,555.41 |

Two facts make `pending` a real choice, not a detail:
- Each monthly export is taken about two days after the month ends. Pending is therefore "not settled yet" when the export is taken, not a final outcome (F-10).
- The one month we see settled shows what pending becomes. In the November 2025 re-export, 31,012 pending lines became 28,123 delivered (90.7%), 1,751 cancelled and 1,138 returned (9.3%) (F-01, `evidence/phase1_findings_details_history.txt`).

## Decision

The headline net revenue counts delivered and pending lines, and leaves out cancelled and returned lines. Three more figures are stored next to it, so any other definition can be read off without a rebuild:
- `pending_net_revenue_ghs`: the pending part of the headline. "Delivered only" is the headline minus this.
- `net_revenue_incl_returns_ghs`: the analyst's definition, with returned lines added back.
- `orders`: distinct orders with at least one counted line. It uses the same lines as the headline, so orders and revenue always describe the same set.

The same rule applies to the promotion window and to every comparison window (ADR-002), so the lift compares like with like. The per-window table `promo_windows` stores all three figures for every window, so the lift under another definition is one SQL query.

## Alternatives considered

### Alternative A: the analyst's rule (leave out cancelled only)

- **How it would work:** count delivered, pending and returned lines.
- **Why it is attractive:** it matches the script Adwoa trusts, so her old numbers and the new ones agree.
- **Why rejected:** a returned line is money given back. Counting it overstates what a promotion earned. Over the whole history the analyst's figure is GHS 6,008,025,112.19, which is 3.19% above the headline (GHS 5,822,403,556.78). The figure is kept as `net_revenue_incl_returns_ghs`.

### Alternative B: delivered lines only (leave pending out)

- **How it would work:** count a line only once its status is final and positive.
- **Why it is attractive:** every counted cedi is settled. Nothing rests on a guess about the future.
- **Why rejected:** pending is mostly future delivered revenue (90.7% in the one month we can see settled). Leaving it out understates the 23 months exported two days after month end by about 11%. It does not understate November 2025, which comes from a re-export 35 days later with almost no pending lines (F-10). That would make Black Friday 2025 and FS2511A/B/C look about 11% stronger than every other promotion, through a difference in export timing alone. Over the whole history, delivered-only is GHS 5,123,983,770.54, which is 12.0% below the headline. The figure stays readable as the headline minus `pending_net_revenue_ghs`.

### Alternative C: pending scaled by its expected settlement rate (90.7%)

- **How it would work:** count 90.7% of pending net revenue.
- **Why it is attractive:** it is the best single estimate of the settled figure.
- **Why rejected:** the rate comes from one month (November 2025) and is applied to 23 others. A stored figure built on that estimate would look measured when it is not. Anyone who wants it can compute it from the stored columns.

### Alternative D: revenue before discount

- **How it would work:** `quantity × unit_price_ghs`.
- **Why rejected:** the brief asks for revenue net of discount. The discount is the whole of Finance's argument.

## Consequences

- **What this buys:** one definition everywhere, which leaves out money that was given back. The three alternative figures sit beside it, so Nana's answer does not depend on a definition nobody can see.
- **What this costs:** the headline counts about 9.3% of pending revenue that will later be cancelled or returned. That is roughly 10.89% × 9.3% ≈ 1.0% of the headline in a month exported two days after month end `[med]`. November 2025 has almost no pending, so other promotions are about 1% flattered against Black Friday 2025 and FS2511A/B/C (F-10).
- **What it costs the client if I am wrong:**
  - If returns should count, every net revenue figure rises by the returned share. Over the history that is 3.19%. The lift moves only where a promotion's return rate differs from its comparison days'. Both figures are stored per window.
  - If pending should not count, the headline falls by about 11% in every month but November 2025.
  - Measured on the history (read-only dry run, `evidence/phase3_step5_dry_run_history.txt`, 72 promotions with a comparison):
    - Returns included (alternative A) moves the net revenue lift by a median of 39.4 percentage points, and changes no promotion's sign.
    - Delivered only (alternative B) moves it by a median of 118.0 points, and turns Black Friday 2024 from +164.2% to negative. Black Friday 2024 fell 3 days before its export, while its comparison Fridays had weeks to settle `[med]`, so delivered-only penalises a sale for its date in the month.
- **What would make me revisit this:**
  - Finance publishes a rule for pending or returned orders.
  - Later exports turn out to settle at a very different rate than 90.7%.
  - Kloud Kart's cost data arrives, which would make a margin figure possible.

## What this survives

- **A re-export that settles more pending lines:** the next build picks up the new statuses (newest export wins, F-01). The rule does not change.
- **The mid-lab change** (last 90 days, by day and category): the same columns aggregate by day.
- **A reader who disagrees:** every figure needed for alternatives A and B is stored per window. Alternative C needs only one multiplication.
