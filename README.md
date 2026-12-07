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
