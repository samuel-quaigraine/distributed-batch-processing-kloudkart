# Memo to Nana

**From:** the data engineer, for Adwoa's team
**Date:** 18 December 2026
**Subject:** Do flash sales pay for themselves, and do we need to rent a cluster?

**In short:** flash sales bring in far more than they give away in discounts, and the extra sales are new, not borrowed from the days around. Whether that is *profit* depends on your margins, which our data does not hold: about half the sales pay if your margin on the goods is above 20%. You do not need a cluster, today or at triple volume. The main caveats are profit (no cost data) and sales still awaiting delivery; all are listed at the end.

## What I found

- **Every promotion sold more than an ordinary day, after its discount.** I compared each sale's hours with the same hours on up to four recent ordinary days of the same weekday. All 72 promotions we could compare did better. After paying GHS 103 million in discounts, they still brought in GHS 414 million more than those ordinary hours. A typical flash sale took about 21 times an ordinary two hours; the two Black Fridays took 2.2 and 2.6 times an ordinary Friday.
- **The gain is mostly new sales.** Over the day before, the sale day and three days after, the sales kept 102% of their gain in total. Appliances is the exception: shoppers bring purchases forward a little, and the days after fall by GHS 17 million.
- **Six sales look weak** (FS2501A, FS2502A, FS2504A, FS2506A, FS2512C, FS2601A). Three are around Christmas and New Year, where the comparison may be unfair; three are phone sales in early 2025.
- **The corrections changed the answer.** The November 2025 orders were delivered twice, which made Black Friday 2025 look twice its size; counted once. App orders were stamped an hour late for 14 months, which hid 10% of flash-sale orders; fixed. Finance's list added GHS 347,583 of discount the app never recorded, all in one fashion sale (17 March 2026), lowering its gain by up to 14%; no other sale moved.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Each promotion against comparable ordinary days | Done, 74 promotions | Promotion table; data findings |
| Is a cluster needed, today and at triple? | No: answered by measurement | Decision record 5 |
| A clean, corrected history Adwoa can query | Done; every row accounted for | Row-by-row check report |
| Corrections with a before and after | Done; each says why | Data findings, F-03 |
| Do sale gains survive the days around? (extra) | Done | Improvement note |

**The cluster question.** One machine the size of Adwoa's laptop produced the identical promotion results in about 4 minutes today and 14 minutes at triple volume, with free software. A rented cluster would add cost and nothing else. Rebuilding the full clean history also runs on one ordinary machine.

## What I recommend

1. **Do not rent a cluster.** Keep the work on one machine.
2. **Ask Finance for the gross margin per category.** For each sale I have worked out the margin it needs to cover its discount; any sale whose real margin is below that number lost money.
3. **Fund flash sales, but question the six weak ones first**, and test phone sales and year-end dates before repeating them.

## What I could not stand behind

- **Profit.** There is no cost data, so I can show revenue and the margin needed, not profit.
- **One in nine order lines is still awaiting delivery.** I count them as sales; about 9% of such lines end up cancelled or returned.
- **Year-end sales** are compared with the December peak before them, which may understate them.
- **Customers who wait longer than three days**, or who would have bought next month, are not measured.
- **Five refunds on Finance's list** match no order; Finance must say which orders they mean.
- **Speed:** a full rebuild takes about 20 minutes, just over the 20-minute goal; redoing one month takes about 4.6 minutes, over the 3-minute goal. The answers are unaffected; corrections reach Adwoa a little later.
