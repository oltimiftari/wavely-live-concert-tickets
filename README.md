# Wavely Live: Concert Ticket Pipeline
A PySpark data pipeline (Bronze → Silver → Gold) that turns a messy ticketing export
into trustworthy numbers for the live-events team.

## Business questions
1. How much revenue did each concert and each artist make so far?
2. How full are the venues? (sell-through = tickets sold / venue capacity)
3. How do sales split by ticket type, and how early before the concert do people buy?

## Data
| File | Rows | Description |
|---|---|---|
| `venues.csv` | 10 | venue, city, country, capacity |
| `concerts.csv` | 30 | artist, venue, concert date |
| `ticket_sales_messy.csv` | 5,150 | one messy sales export (price per ticket in EUR) |

## Architecture
```
CSV files
   │
   ▼
Bronze      raw export as strings + _source_file + _ingested_at   (5,150 rows)
   │
   ▼
Silver      cleaned, typed, deduplicated sales                    (4,848 rows)
Quarantine  rejected rows with a `reason` column                  (302 rows)
   │
   ▼
Gold        concert_revenue, artist_revenue, venue_sellthrough,
            ticket_type_sales, purchase_timing
   │
   ▼
Quality checks (pipeline stops if one fails)
```
Every Bronze row ends up in exactly one place: 5,150 = 4,848 (Silver) + 302 (Quarantine).


## Data problems found and cleaning rules
Nothing was assumed: every rule below comes from an exploration step of the real export.

| Problem found | Evidence | Rule | Result |
|---|---|---|---|
| Exact duplicate rows | 5,150 rows, only 5,000 distinct; no `sale_id` with conflicting versions | Keep the first copy, quarantine the others (`duplicate_copy`) | 150 rows |
| Missing `quantity` | 152 unique rows with no value | Quarantine (`invalid_quantity`). Revenue cannot be calculated and the value is not guessed | 152 rows |
| Missing `buyer_country` | 244 unique rows | Keep. It is not needed for the business questions | kept |
| `ticket_type` casing | 9 spellings for 3 types (`standard`, `Standing`, `VIP`, ...) | `lower(trim(...))` | standardized |
| `buyer_country` casing | `AT` and `at`, `de` and `DE`, ... | `upper(trim(...))` | standardized |
| 4 price formats | `€65.90`, `77.90 EUR`, `84.90`, `78,90` | Remove `€` and `EUR`, comma becomes dot, cast to `DECIMAL(10,2)` | all converted |
| 3 date formats | `2026-06-11 00:36:00`, `02.07.2026 00:19`, `11/01/2027 12:11` | Parse to one timestamp. Day comes before month: the first number reaches 31, the second never exceeds 12 | 0 parse failures |

### Protection rules (no bad rows found, but kept in the pipeline)
Rows would go to Quarantine with these reasons: `invalid_price` (missing or not positive),
`invalid_sold_at` (unreadable date), `unknown_concert`, `invalid_ticket_type`,
`sold_after_concert`. A row with several problems gets the first matching reason.

### Quarantine summary
| Reason | Rows |
|---|---|
| `invalid_quantity` | 152 |
| `duplicate_copy` | 150 |
| **Total** | **302** |


## Financial accuracy: why DECIMAL(10,2)
All money columns (`price_eur`, `revenue_eur`) are `DECIMAL(10,2)`, never float.
- Float stores most decimal values such as 0.10 or 65.90 only approximately in binary.
  Summing thousands of them can leave tiny errors, so totals may not match to the cent.
- Decimal stores the exact value, so sums are exact and can be compared with `==`.
- The price in the export is **per ticket**, so revenue = `quantity × price_eur`.
  Multiplying before summing gives the money of each sale line.
- Sums of decimals stay decimal. The result is cast back to `DECIMAL(10,2)`.
- The only float in the project is a copy of the artist revenue column used to draw the chart.
  It is never used in a calculation.

## Quality checks
`run_checks()` runs 10 checks. If one fails, it raises an error and the pipeline stops.

| Check | What it protects |
|---|---|
| `sale_id` is unique in Silver | no double counting |
| quantity and price are positive | no invalid money |
| every sale has a known concert | no lost revenue in joins |
| every concert has a known venue | sell-through can be calculated |
| tickets do not exceed capacity | sell-through is realistic |
| **Reconciliation of rows:** Bronze = Silver + Quarantine | no row is lost |
| **Reconciliation of revenue:** Silver = `concert_revenue` | Gold matches Silver |
| Silver = `artist_revenue` | Gold matches Silver |
| Silver = `ticket_type_sales` | Gold matches Silver |
| Silver = `purchase_timing` | Gold matches Silver |

## Idempotency
Every table is written with `mode("overwrite")`, so a rerun replaces the data and never adds to it.
`run_pipeline()` was run twice. Both runs gave the same result:
- the same row counts in Bronze, Silver and Quarantine
- the same full content in all 5 Gold tables
- the same total revenue: **906,080.10 EUR**

Only `_ingested_at` changes between runs, which is expected.


## Results

**Total revenue: 906,080.10 EUR from 11,269 tickets** (4,848 valid sales).

### 1. Revenue per concert and per artist
![Revenue per artist](revenue_per_artist.png)

| Top artists | Concerts | Tickets | Revenue (EUR) |
|---|---|---|---|
| Ludovico Einaudi | 4 | 1,474 | 112,880.60 |
| Dua Lipa | 3 | 1,206 | 98,563.40 |
| Calvin Harris | 3 | 1,151 | 95,668.90 |
| Taylor Swift | 3 | 1,054 | 89,715.60 |

- Best single concert: **Dua Lipa, Ondrej Nepela Arena (C016): 40,225.30 EUR**.
- Einaudi leads partly because he has 4 concerts. Per concert, Dua Lipa earns more
  (about 32,850 EUR against about 28,220 EUR).

### 2. Venue sell-through
- Highest: **Dua Lipa at Lucerna Music Bar, 53.0%** (424 of 800 seats).
- Lowest: **Ludovico Einaudi at Olympiastadion, 0.49%** (338 of 69,000 seats).
- Every concert sold between 329 and 424 tickets, whatever the size of the venue.
  So sell-through is mainly decided by capacity: small venues are fuller, stadiums are almost empty.
- No concert is over capacity.

### 3. Ticket types and purchase timing
| Ticket type | Tickets | Share of tickets | Revenue (EUR) | Share of revenue |
|---|---|---|---|---|
| standard | 6,240 | 55.37% | 415,801.00 | 45.89% |
| standing | 4,007 | 35.56% | 252,245.30 | 27.84% |
| vip | 1,022 | 9.07% | 238,033.80 | 26.27% |

VIP is only 9% of tickets but 26% of revenue.

| Bought before the concert | Tickets | Share |
|---|---|---|
| 0-7 days | 375 | 3.33% |
| 8-30 days | 1,181 | 10.48% |
| 31-90 days | 3,169 | 28.12% |
| 91-180 days | 4,381 | 38.88% |
| 181+ days | 2,163 | 19.19% |

About 58% of tickets are bought more than 90 days before the concert. Purchases happen
between 1 and 297 days before the concert. No sale is on or after the concert day.
The time groups have different lengths, so they are not "sales per day".


## Assumptions and limitations
- **Future-dated sales.** `sold_at` runs from 2026-06-01 to 2027-03-25, so part of the sales is dated
  after the day this project was run (7 December 2026). The export looks like generated course data:
  every sale is dated before its own concert date, and no sale is on or after the concert day.
  All recorded sales are counted as valid, so "revenue so far" means "all revenue in the export".
  This is an open question for the course team. If only sales up to a cut-off date should count,
  it is one extra filter in the Silver step, and `run_pipeline()` recalculates everything.
  Sensitivity: 773 of the 4,848 valid sales (1,768 tickets, 142,913.20 EUR, about 15.8% of revenue)
  are dated after 7 December 2026. If only sales up to that date counted, total revenue would be
  **763,166.90 EUR** instead of 906,080.10 EUR.
- **Missing `quantity`.** 152 rows are quarantined and not guessed. Their revenue is not in the totals.
- **Sell-through is a snapshot.** It uses the tickets recorded in the export. For concerts that have not
  happened yet, sales may continue.
- **Purchase timing groups** (0-7, 8-30, 31-90, 91-180, 181+ days) were chosen by us.
  They have different lengths, so they are not "sales per day".
- **Chart.** The chart uses a float copy of the revenue column for drawing only. All calculations use DECIMAL.
- **Stretch goal not done.** The comparison of revenue with Deezer fans is not part of this version.

## How to run
1. Open `capstone_b_concerts.ipynb` in Google Colab.
2. Run the setup cells. The notebook downloads the course data and starts Spark.
3. Choose **Runtime → Run all**, or run `run_pipeline()`.
4. The tables are written to `capstone_lake/concerts/` (bronze, silver, quarantine, gold).
   Colab deletes these files when the session ends, but `run_pipeline()` recreates them.

## Repository
- `capstone_b_concerts.ipynb`: the full notebook (exploration, pipeline, checks, results)
- `revenue_per_artist.png`: chart used in this README
