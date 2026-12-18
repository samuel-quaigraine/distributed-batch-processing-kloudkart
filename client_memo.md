# Memo to Nana

**From:** the data engineer, for Adwoa's team
**Date:** 18 December 2026
**Subject:** Do flash sales pay for themselves, and do we need to rent a cluster?

**In short:** flash sales bring in far more than they give away in discounts. Taken together, their extra sales are mostly new, not borrowed from the days around them. Whether that is *profit* depends on your margins, which our data does not hold: about half the sales pay if your margin on the goods is above 20%. You do not need a cluster, today or at triple volume. The main caveats are profit (no cost data) and orders still awaiting delivery; all are listed at the end.

## What I found

- **Every sale we could compare sold more than an ordinary day, after its discount.** I compared each sale's hours with the same hours on up to four recent ordinary days of the same weekday. All 72 of the 74 promotions with such days did better; the first two had none. After paying GHS 103 million in discounts, they still brought in GHS 414 million more than those ordinary hours. A typical flash sale took about 21 times an ordinary two hours; the two Black Fridays took 2.2 and 2.6 times an ordinary Friday.
- **The gain is mostly new sales.** Over the day before, the sale day and three days after, the 67 sales with clean comparisons kept 102% of their gain in total. But 8 of them kept less than half, and appliance shoppers bring purchases forward: the days after appliance sales fall by GHS 17 million.
- **Six sales look weak:** fashion on 3 January 2025, phones on 9 February, 2 April and 3 June 2025, appliances on 30 December 2025, groceries on 1 January 2026. Three are around Christmas and New Year, where the comparison may be unfair; three are phone sales.
- **The corrections changed the answer.** The November 2025 orders were delivered twice, which made Black Friday 2025 look 2.8 times Black Friday 2024 instead of 1.4 times; counted once. App orders were stamped an hour late for 14 months, which hid 10% of flash-sale orders; fixed. Finance's list added GHS 347,583 of discount the app never recorded, all in the fashion sale of 17 March 2026, lowering its gain by up to 14%; no other sale moved.

## What I built

| What you asked for | Status | Where Adwoa can show you |
|---|---|---|
| Each promotion against comparable ordinary days | Done, 74 promotions | The promotion results table |
| Is a cluster needed, today and at triple? | No, measured | The written decision on machines |
| A clean, corrected history Adwoa can query | Done; every order line and click accounted for | The row-by-row check |
| Finance's corrections, with before and after | Done; each corrected line says why | The data findings report |
| Do sale gains survive the days around? (extra) | Done, with the margin each sale needs | The extra-work note |

**The cluster question.** One machine with the power of an ordinary laptop (2 processors, 2 GB of memory) produced the identical promotion results in about 4 minutes today and 14 minutes at triple volume, with free software. A rented cluster would add cost and nothing else.

## What I recommend

1. **Do not rent a cluster.** Keep the work on one machine.
2. **Ask Finance for the gross margin per category.** For each sale I have worked out the margin it needs to cover its discount; any sale whose real margin is below that number lost money.
3. **Fund flash sales, but question the six weak ones first**, and test phone sales and year-end dates before repeating them.

## What I could not stand behind

- **Profit.** There is no cost data, so I can show revenue and the margin needed, not profit.
- **One in nine order lines is still awaiting delivery.** I count them as sales; about 9% of such lines end up cancelled or returned. Black Friday 2024 is the extreme: 72% of its sale was still awaiting delivery; counting delivered orders only, it would not beat an ordinary Friday.
- **Year-end sales** are compared with the December peak before them, which may understate them.
- **Customers who wait longer than three days**, or who would have bought next month, are not measured. One sale's figure for the days around it is a lead to check, not a verdict.
- **Five refunds on Finance's list** match no order; Finance must say which orders they mean.
- **Speed:** a full rebuild takes about 20 minutes, just over the 20-minute goal; redoing one month takes about 4.6 minutes, over the 3-minute goal. The answers are unaffected; corrections reach Adwoa a little later.
