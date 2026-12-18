# Memo to Nana

**From:** the data engineer, for Adwoa's team
**Date:** 18 December 2026
**Subject:** Do flash sales pay for themselves, and do we need a cluster or a bigger laptop?
**Attached:** the promotion results table, the decision on machines, the row-by-row check, the data findings report, the extra-work note.

**In short:** flash sales bring in far more than they give away, and the extra sales are mostly new. Whether that is profit depends on your margins, which our data does not hold: about half the sales pay if your margin is above 20%. You need neither a cluster nor a bigger laptop, today or at triple volume. The caveats are at the end.

## What I found

- **Every sale we could compare beat ordinary days, after its discount.** Each sale was compared with the same hours on up to four recent ordinary days of the same weekday. All 72 sales that had such days did better; the first two had none. After GHS 103 million of discounts they brought in GHS 414 million more. A typical flash sale took about 21 times an ordinary two hours; the Black Fridays took 2.2 and 2.6 times an ordinary Friday.
- **The gain is mostly new.** Over the day before, the sale day and three days after, the 67 sales with clean comparisons kept 102% of their gain. But 8 kept less than half, and appliance shoppers buy early: the days after appliance sales fall by GHS 17 million.
- **Six sales look weak:** fashion on 3 January 2025; phones on 9 February, 2 April and 3 June 2025; appliances on 30 December 2025; groceries on 1 January 2026. Three fall at year end, where the comparison may be unfair.
- **The corrections changed the answer.** November 2025 orders were delivered twice, which made Black Friday 2025 look 2.8 times Black Friday 2024 instead of 1.4. App orders were stamped an hour late for 14 months, hiding 10% of flash-sale orders. Finance's list added GHS 347,583 of discount, all in the fashion sale of 17 March 2026, lowering its gain by up to 14%.

## What I built

| What you asked for | Status | Detail in the attachment |
|---|---|---|
| Each promotion against comparable ordinary days | Done, 74 promotions | The promotion results table |
| A cluster or a bigger laptop, today and at triple? | Neither, measured | The decision on machines |
| A clean, corrected history Adwoa can query | Done; every order line and click accounted for | The row-by-row check |
| Finance's corrections, before and after | Done; each corrected line says why | The data findings report |
| Do sale gains survive the days around? (extra) | Done, with the margin each sale needs | The extra-work note |

**The cluster question.** A machine with the power of an ordinary laptop produced identical results in about 4 minutes today and 14 minutes at triple volume. That machine was set to the size of the laptop Adwoa's report runs on today, so a bigger laptop is not needed either. A cluster would add cost and nothing else.

## What I recommend

1. **Do not rent a cluster or buy a bigger laptop.**
2. **Ask Finance for the margin per category.** Any sale whose real margin is below the margin I worked out for it lost money.
3. **Fund flash sales, but question the six weak ones**, and test phone sales and year-end dates before repeating them.

## What I could not stand behind

- **Profit:** there is no cost data, so I show revenue and the margin needed, not profit.
- **Orders awaiting delivery:** one line in nine; I count them as sales, and about 9% end up cancelled or returned. For Black Friday 2024 it was 72%; on delivered orders alone it would not beat an ordinary Friday.
- **Year-end sales** are compared with the December peak, which may understate them.
- **Shoppers who wait more than three days** are not measured.
- **Five refunds on Finance's list** match no order; Finance must say which orders they mean.
- **Speed:** a full rebuild takes about 20 minutes, just over the goal; one month about 4.3 minutes, over the 3-minute goal. The answers are unaffected; corrections reach Adwoa a little later.
