# Data findings — Kloud Kart

## Summary

Nana's question is whether flash sales pay for themselves. Every number below is measured on the full history (cohort `cohort_1`, 2024-10-01 to 2026-09-30). The profile ran on 2026-12-15 in the pinned Spark container (4 CPUs, 6 GB) and took 36 min 50 s. Evidence files are listed in each finding.

Two problems would change the answer on their own:
- **F-01:** the November 2025 order export was delivered twice. Black Friday 2025 and the three November flash sales count every order twice, so they look about twice as strong as they were. This error favours Marketing.
- **F-02:** for 14 months, app orders were recorded 60 minutes after they happened. Flash sales last two hours, so 29% of app sale orders (24,884 of 85,089) are recorded after their sale ended. All flash sales together show 9.8% fewer orders than they had. This error favours Finance.

**F-03:** Finance's corrections add GHS 347,582.51 of discount that was never recorded on 1,884 app promotion lines. Without them, net revenue from promotions is overstated.

The other findings are handled by pipeline rules and move the answer much less. Eleven things that look wrong are fine; they are listed below so nobody "fixes" them. No column holds a name, phone number, email or address; `customer_id` is a pseudonymous number.

## Reconciliation

Raw rows from the export manifest (`evidence/raw_manifest_history.sha256`), and what the Phase 3 pipeline drops, with a reason code. The event and order-line rows are confirmed on the built tables: every count below equals the reconciliation of runs 20261215T133222Z-e459f297 (events) and 20261215T154523Z-29915dcb (order lines), in `lake.kk.reconciliation` and `work/reports/reconcile_history.json`. The correction rows are confirmed by run 20261216T024947Z-b00b6fc1, which also balanced events and order lines again: 1,891 = 1,884 applied + 5 + 2 rejected (`evidence/phase3_step4_state_history.txt`). The first complete rebuild from the exports, run 20261216T043530Z-523e3555 (no `--from-step`), gives every number below again: 55 balance units, 0 unbalanced, row ids missing / written twice / no raw ancestor 0 / 0 / 0 for events, order lines and corrections. The three timed rebuilds of the final redesign series (2026-12-17, `evidence/final2_rebuild_history_run1.log`, `evidence/final2_rebuild_history_run2.log`, `evidence/final2_rebuild_history_run3.log`) balance again on every unit, with row ids missing / written twice / no raw ancestor 0 / 0 / 0 and 0 unbalanced event files; the golden check passes on all 10 tables (`evidence/final2_golden_history.txt`). The full page, with every month, every export file and every run recorded, is `reports/reconcile_report.html` (built by `work/jobs/reconcile_report.py`).

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Order lines, raw (25 export files) | 5,310,290 | | |
| Order lines after the re-export is removed | 5,089,479 | −220,811 | `REEXPORT_DUPLICATE` (F-01): the older copy of each line is kept as history, not counted |
| Order lines outside the history | 5,089,479 | 0 | none found |
| Events, raw (old platform 35,338,244 + new 72,585,144) | 107,923,388 | | |
| Events after identical repeats are removed | 107,493,893 | −429,495 | `DUPLICATE_EVENT` (F-05); equals the generator's own event count in `evidence/phase0_generate_history.txt` |
| Events inside the history | 107,493,310 | −583 | `OUT_OF_HISTORY` (F-08): 113 before, 470 after |
| Finance corrections, raw | 1,891 | | |
| Corrections that match an order line | 1,886 | −5 | `NO_MATCHING_LINE` (F-03) |
| Distinct lines corrected | 1,884 | −2 | `REPEATED_CORRECTION` (F-03): same line, same value |
| Corrections applied to `lake.kk.order_lines` | 1,884 | 0 | one MERGE; GHS 347,582.51 of discount added |
| Check: app promo lines with discount 0 (not FREEGIFT) | 1,884 → 0 | 0 | every one is corrected, and nothing else is: after the MERGE, 0 remain, and only those 1,884 lines differ from the tagged snapshot |
| Products / promotions | 1,200 / 74 | 0 | none dropped |

## Findings, ranked by risk

### F-01: November 2025 orders exported twice — Severity: Critical

- **What it is:** the file `orders/export_date=2026-01-05` is a second copy of the 2025-12-02 export. It holds the same 220,811 lines, for order dates 2025-11-01 00:00:26 to 2025-12-01 00:59:11. 189,799 lines are identical. The other 31,012 differ only in `status`, and every one moved from `pending` to a final status: 28,123 delivered, 1,751 cancelled, 1,138 returned.
- **How I detected it:** I counted rows per (order_id, line_no) key across all exports, and listed which exports share keys (`orders.duplicates` in `work/reports/profile_history.json`). Then I compared status per key between the two files (`evidence/phase1_findings_details_history.txt`). `[high]`
- **Scale:** 220,811 lines, 4.2% of all raw order lines. 100% of November 2025 is doubled.
- **Effect on the client's number:** Black Friday 2025 reads 30,064 lines but has 15,032: exactly 15,032 in each export. The November flash sales FS2511A/B/C read 7,122 / 8,230 / 8,814 lines and have half of that. The ordinary November days used as their baseline double too, so the absolute lift doubles. The % lift moves less, depending on how many baseline days fall in October `[med]`. Without this fix, Black Friday 2025 looks 2.8 times as big as Black Friday 2024 (30,064 against 10,792 lines) instead of 1.4 times (15,032), which is the strongest single argument for Marketing's side.
- **What I did about it:** pipeline rule: one row per (order_id, line_no), keeping the row from the latest `exported_at`. The newer export carries the final status. The older copy is never counted, and it stays in the raw folder untouched.
- **Residual risk:** a future re-export could repeat a month again. The rule handles that by key, whatever the file name. A re-export that changed prices rather than status would need its own rule. None exists here: only `status` differs.

### F-02: App order times are 60 minutes late from March 2025 to April 2026 — Severity: Critical

- **What it is:** for `channel = 'app'`, `order_ts` is the real order time plus 60 minutes when the real time falls in [2025-03-01 00:00, 2026-05-01 00:00). Web and WhatsApp orders, and app orders outside that range, are within 1 minute of their purchase event. The shift spans the old platform and every new app version from 5.0.2 to 5.4.4, so it isn't one app build.
- **How I detected it:** I matched each order to its purchase event in the clickstream on `order_id`, and measured `order_ts` minus the event time per channel and day (`work/jobs/profiling/check_order_ts_shift.py`, `work/reports/order_ts_shift_history.json`, edges in `evidence/phase1_order_ts_shift_edges_history.txt`). The month exports agree. From the 2025-04-02 export to the 2026-05-02 export, each file's latest `order_ts` is about 00:58 on the next month's first day. Before that, it is 23:59. `[high]`
- **Scale:** 724,621 of 724,622 app orders inside the range are shifted, and 0 of 520,251 outside it. The single unshifted order in the range was bought at 2026-04-30 23:59:38 and recorded at 2026-05-01 00:00:19, so the cut-off follows the real order time. All 2,894,210 orders have a purchase event, with none missing.
- **Effect on the client's number:** counting orders inside the 72 two-hour flash windows by recorded time:

  | Channel | By real purchase time | By recorded `order_ts` | Pushed out of the window | Pulled in from before it |
  |---|---|---|---|---|
  | App | 85,089 | 65,128 (−23.5%) | 24,884 | 4,923 |
  | All channels | 197,609 | 178,172 (−9.8%) | | |

  Adwoa's method uses the recorded time. It understates flash-sale orders by 9.8%, and credits 4,923 pre-sale orders to sales they came before. This error favours Finance. 38,689 flash-sale lines carry the sale's code but sit 120–180 minutes after its start: the same shift, seen from the order lines. No flash-sale line sits later than that. Across all promotions, 39,189 coded lines fall outside their window, so the other 500 are Black Friday lines. The two 24-hour Black Friday windows barely move: 166 app orders out, 50 in.
- **What I did about it:** pipeline rule: the curated order time is the purchase event's time. The raw `order_ts` is kept in its own column for audit, and shifted orders carry reason `ORDER_TS_APP_PLUS_1H`. I chose the event over "subtract an hour in the date range" because the recorded hour 2026-05-01 00:00–01:00 holds both shifted and unshifted orders, and only the event can tell them apart.
- **Residual risk:** I don't know why it happened `[guess: a time-zone or daylight-setting fault in the app order feed]`. If a future order had no purchase event, the fallback is the date-range rule, which can be wrong for orders recorded in that one hour. Monthly partitions must use the corrected time, or shifted app orders from a month's last hour land in the next month.

### F-03: App promotion lines recorded with no discount (Finance corrections) — Severity: High

- **What it is:** Finance's list (`/home/jovyan/data/history/corrections/finance_corrections.csv`, all raised on 2026-09-18) holds 1,891 rows keyed by (order_id, line_no). 1,886 carry the reason "promo discount not recorded on app orders". They hit app lines from the new-schema exports, all with discount 0. 5 carry "customer complaint refund" and point at order IDs that don't exist (KK-91950602, KK-92266425, KK-94277295, KK-97696443, KK-97820888).
- **How I detected it:** a left anti join from corrections to order lines, counts per key, and the current discount on matched lines (`corrections` and `followup.unmatched_corrections` in `profile_history.json`). `[high]`
- **Scale:** 1,884 distinct lines. Two lines appear twice with the same value, and no two rows conflict. No correction hits a line duplicated by F-01. The added discount per line runs from GHS 6.50 to GHS 22,769.50, GHS 347,582.51 in total over the 1,884 distinct lines (`evidence/phase1_corrections_distinct_total.txt`; summing all 1,886 rows double-counts the two repeats and gives 347,812.51).
- **Effect on the client's number:** without the corrections, net revenue on app promotion lines is overstated by GHS 347,582.51. That makes sales look better than they were, which favours Marketing. These are the only coded lines with no discount apart from FREEGIFT, so after the corrections every promotion line carries its discount. All 1,884 corrected lines carry one promotion code, **FS2603A** (Fashion flash sale, 2026-03-17 18:00–20:00); 1,872 of them fall inside its window (`evidence/phase3_step5_findings_history.txt`). GHS 307,125.81 of the added discount sits on delivered or pending lines, which count as revenue (`decisions/ADR-001`); the rest is on cancelled or returned lines. Without the corrections, FS2603A's window net revenue (GHS 2,254,721.63 after) and its lift (GHS 2,175,218.03 after, +2,736.0%) would each be up to GHS 307,125.81 higher, about 14%. No other promotion moves.
- **What I did about it:** apply each correction as a merge on (order_id, line_no), keeping the value before it and the reason. A repeat with the same value is applied once (`REPEATED_CORRECTION`). The 5 orphans are rejected (`NO_MATCHING_LINE`), kept in a rejects table, and reported to Finance.
- **Applied (run 20261216T024947Z-b00b6fc1, 2026-12-16, `evidence/phase3_step4_state_history.txt`):** 1,884 lines corrected in one commit, 5 `NO_MATCHING_LINE` (GHS 1,136.00), 2 `REPEATED_CORRECTION` (GHS 230.00), 0 `INVALID_VALUE`, 0 `NO_CHANGE`. The snapshot before the corrections is kept as the tag `before_corrections`, so both versions can be queried. Before → after, over all 5,089,479 lines and all statuses: total discount GHS 113,329,123.69 → 113,676,706.20; net revenue GHS 6,359,239,344.68 → 6,358,891,762.17 (−347,582.51). Only March 2026 changes between the two versions. The line count, every other column, and the other 23 months are identical. `[high]`
- **Residual risk:** the 5 refunds total GHS 1,136.00 and belong to orders we don't have. They change no promotion number in our data, but Finance may expect them to show somewhere.

### F-04: The platform move changed event names, price units and IDs — Severity: High

- **What it is:** at the July 2025 switch, events changed from `page_view` / `cart_add` to `view` / `add_to_cart`. The price changed from `price_ghs` (DOUBLE, cedis) to `price_pesewas` (BIGINT, 1/100 cedi). Old event and session IDs change format, `app_version` appears, and in orders `customer_id` changes type (F-09). The old platform covers 2024-09-30 to 2025-07-12 with 35,338,244 events. The new one covers 2025-07-13 to 2026-10-01 with 72,585,144.
- **How I detected it:** schema footers per file (`work/reports/inventory_history.json`), then vocabularies, ID patterns and prices per platform (`click_old`, `click_new` in `profile_history.json`). `[high]`
- **Scale:** every event; 446 days on the new platform.
- **Effect on the client's number:** read naively, every flash sale after July 2025 has 0 views and 0 cart adds, and event prices are 100 times too high. That is 43 of the 74 promotions.
- **What I did about it:** one explicit schema per platform (`work/jobs/schemas.py`). Event names map to one vocabulary, and prices are stored in pesewas as integers (old `price_ghs × 100`, rounded, checked: 0 values with more than 2 decimals).
- **Residual risk:** low once the mapping is tested. A third platform change would be caught by the schema gate (Phase 6).

### F-05: New-platform events repeated in February 2026 — Severity: Medium

- **What it is:** 429,495 events appear twice, every pair identical. All are in February 2026, each in exactly 2 daily files, never in the micro-batch files.
- **How I detected it:** counts by `event_id` and by full row, then by source file and month (`click_new.duplicates`, `followup.new_platform_duplicates`). `[high]`
- **Scale:** 0.59% of new-platform events, all within one month.
- **Effect on the client's number:** none of the 429,495 repeats falls inside a February flash window (0 of 429,495). They fall on 10, 11 and 12 February 2026, where every event of the day arrived twice (49.9–50.0% of each day's raw events), plus 124 on 9 February and 290 on 13 February (`evidence/phase3_f05_repeats_in_windows_history.txt`, from `lake.kk.rejects`). So the sales' own counts are untouched. The risk is in their baselines: FS2602A (Thursday 19 February) would compare against Thursday 12 February, and FS2602C (Wednesday 25 February) against Wednesday 11 February, both doubled. A doubled baseline day lowers the lift of those two sales. FS2602B (Sunday) is not affected. By type: 321,591 views, 44,021 cart adds, 20,411 purchase events, 26,808 searches, 16,664 wishlist adds. Orders and revenue come from the order exports, so they are not affected. Confirmed on the promotion table: FS2602C uses Wednesday 11 February and FS2602A Thursday 12 February as comparison days (`evidence/phase3_step5_findings_history.txt`), so without the repeat removal those two comparisons would have been doubled.
- **What I did about it:** keep one row per `event_id` (`DUPLICATE_EVENT`).
- **Residual risk:** low. The pairs are identical, so which copy is kept doesn't matter.

### F-06: A 47-hour outage at the switch — Severity: Medium

- **What it is:** the last old-platform event is at 2025-07-12 00:35:57 and the first new one at 2025-07-13 23:16:45. Orders: 36 on 2025-07-12 (the 15-day median is 3,300), 0 on 2025-07-13. No other day in the 730 is missing.
- **How I detected it:** rows per day and hour per source (`daily_gaps` and `orders_per_day.gaps` in `profile_history.json`). `[high]`
- **Scale:** 2 days of 730.
- **Effect on the client's number:** if these days become baseline days for a sale on the same weekday, that baseline falls and the lift rises. FS2507A falls in July 2025.
- **What I did about it:** a day with fewer than 50% of the median events of the 15 days centred on it never serves as a comparison day (`decisions/ADR-002`, `LOW_TRAFFIC`). Only 2025-07-12 (ratio 0.002) and 2025-07-13 (0.001) fall under it. On the built table, 2025-07-12 came up once, as FS2508C's sixth-week candidate, and was skipped; 2025-07-13 was never a candidate.
- **Residual risk:** sales lost during the outage can't be recovered. No promotion window or comparison day uses those two days, so the memo does not raise it.

### F-07: Events filed in a later folder than their date — Severity: Medium

- **What it is:** 158,061 old-platform events sit in the next month's folder. On the new platform, 9,678,736 events sit in an `ingest_date` folder 1 to 7 days after their event day.
- **How I detected it:** folder date compared with event date (`folder_lag` in `profile_history.json`). `[high]`
- **Scale:** 13.3% of new-platform events arrive at least a day late.
- **Effect on the client's number:** none if everything is read by event time. But a single-month reprocess that reads only that month's folders would miss events, and under-count sales near the end of a month.
- **What I did about it:** curated events are partitioned by event time. A month reprocess also reads the next month's old folder, or the next 7 days of new folders.
- **Residual risk:** an event later than 7 days would be missed by a month reprocess. A check counts events that land beyond that limit.

### F-08: Events outside the history — Severity: Low

- **What it is:** 113 events on 2024-09-30 (10 of them in the `year=2024/month=09` folder) and 470 on 2026-10-01. No order falls outside the history.
- **How I detected it:** min and max event time against 2024-10-01..2026-09-30. `[high]`
- **Scale:** 583 events, 0.0005%.
- **Effect on the client's number:** none on any promotion. All are around midnight at the edges.
- **What I did about it:** reject with reason `OUT_OF_HISTORY`.
- **Residual risk:** none.

### F-09: customer_id changed type — Severity: Low

- **What it is:** order exports up to 2025-07-02 store `customer_id` as an integer (e.g. 266521). From 2025-08-02 it is text: `C` plus 7 zero-padded digits (e.g. C0063988).
- **How I detected it:** the type in the Parquet footer per file, and value patterns per schema version. `[high]`
- **Scale:** every order line.
- **Effect on the client's number:** none on the promotion table, which doesn't count customers. A count of repeat customers across the move would be wrong unless both forms are mapped to one.
- **What I did about it:** stored as text, as delivered. Whether the two forms denote the same customer is unknown, so they are not merged.
- **Residual risk:** listed under "Could not verify".

### F-10: November 2025 statuses are final, other months are not — Severity: Low

- **What it is:** each monthly export is taken about two days after the month ends. At that point 7.4% to 14.3% of a month's lines are still `pending` (23 of 24 months; about 11% over all lines). November 2025 is kept from the 2026-01-05 re-export (F-01), 35 days after the month, so under 0.05% of its lines are pending (shown as 0.0% at one decimal).
- **How I detected it:** status share per order month and per export contract, after the F-01 rule (`work/jobs/adhoc/orders_by_version.py`, `evidence/phase3_orders_by_version_history.txt`). `[high]`
- **Scale:** about 11% of lines in each of the other 23 months.
- **Effect on the client's number:** in the re-export, 31,012 pending lines became 28,123 delivered, 1,751 cancelled and 1,138 returned, so 9.3% of pending lines end up cancelled or returned (F-01). If net revenue counts `pending` lines, every month except November 2025 is overstated by about 11% × 9.3% ≈ 1.0% against November `[med]`. That flatters the other promotions slightly against Black Friday 2025 and FS2511A/B/C. Treating `pending` as not yet revenue would understate them by about 11% instead. It would also distort single promotions: pending sits in the last days before an export, so Black Friday 2024 (3 days before its export) has 71.8% of its window revenue pending, against 0.0% on each of its four comparison Fridays (`evidence/phase3_step5_state_history_run2.txt`). Counting delivered lines only turns its lift from +164.2% to negative.
- **What I did about it:** statuses are stored as the newest export delivers them. The promotion table counts delivered and pending lines, and stores the pending part and the returns-included figure beside it (`decisions/ADR-001`).
- **Residual risk:** the last months of the history will always carry more `pending` lines than older ones if exports are re-taken later.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Time-zone change at the platform move | Platform moves often change time zones | Both platforms peak at 20:00. In 72 of 72 flash windows the event peak falls in the window's first 2 hours, on both platforms. Ghana uses UTC all year, so no daylight change applies. |
| FREEGIFT lines at price 0 | A code missing from the calendar, on lines with no price | 11,637 lines, every one at price 0 with no discount: a giveaway item added to an order. It adds 0 revenue, and it isn't a promotion to measure. |
| Lagos orders (about 5%) | A Ghanaian retailer selling in Nigeria | 4.86% to 5.17% of lines in every one of 24 months, on both platforms. That is a steady market, not an injected error. |
| Black Friday lasts 24 h with category `ALL` | Every other promotion is 2 h and one category | It is store-wide by design. Its traffic peaks 19–20 h after midnight, the normal evening peak. |
| NULL `customer_id` on 11,048,623 old-platform events | Missing keys | They are guest browsers: 0 NULLs on purchase events. |
| Search events with no product or price | Missing values | The NULL product rows equal the search rows exactly, on both platforms (2,210,237 and 4,541,088). |
| No `app_version` on 32,835,744 new events | Missing values | That count equals the mobile_web plus desktop rows exactly. Browsers have no app version. |
| Event and session IDs change length | Looks like a format change | Counters crossing a digit boundary. Each length switches once, in date order (`evidence/phase1_findings_details_history.txt`). |
| Event prices at 60–90% of list | Prices that disagree with the catalogue | The discounted prices shown during promotions. Only the listed discount rates appear. |
| Order export contract changed in mid-2025 (V1 to 2025-07-02, V2 from 2025-08-02) | A new export format could change what the fields mean | Checked per contract after the F-01 rule (`evidence/phase3_orders_by_version_history.txt`): channel 46.9/43.0/10.1% vs 47.0/43.0/10.0% (web/app/whatsapp), status and city shares within 0.7 points, 1.759 vs 1.758 lines per order, NULLs only in `promo_code` on both. Every discounted line equals its promotion's advertised rate (97,038 V1, 215,602 V2) and every unit price equals the list price except FREEGIFT. The only difference is the F-03 lines (1,884 V2 app). The contract boundary is the export month (orders from 2025-07-01 are in V2), not the platform switch on 2025-07-12. |
| Order volume growth and large Decembers | Uneven monthly volume | 152,021 lines in Oct 2024 against 256,672 in Sep 2026 is the business growing. December peaks in both years (237,261 and 321,352). |

## Could not verify

- **Why app order times were shifted.** The rule rests on the data alone. Kloud Kart's app team would have to confirm the cause.
- **The 5 complaint refunds.** Their order IDs exist nowhere in the exports, and Finance must say which orders they mean.
- **Whether `customer_id` values before and after the move denote the same people** (F-09).
- **Whether cancelled (283,803) and returned (164,964) lines count as revenue.** These are raw lines, counted before the F-01 copy is removed. This is a definition, not a data fault. It is decided in an ADR, and the memo shows the effect.
- **What the 49,388 zero-price events are** (17,953 old, 31,435 new). Probably FREEGIFT items `[guess]`; not checked.
- **From the lift definition:** pull-forward (shoppers waiting for a sale), attribution, and margin. Cost data doesn't exist, so net revenue isn't profit.
