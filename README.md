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
