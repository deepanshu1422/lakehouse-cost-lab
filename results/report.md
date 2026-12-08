# Lakehouse Cost Lab: results

Generated 2026-12-08T12:25:55+00:00 on arm64 (12 cores). Dataset: 25,000,000 synthetic clickstream rows over 30 days, 5.28 GB of raw CSV. Each query: 1 warm-up + 5 timed runs, median reported.

## Storage

| Layout | Data files | Avg file | Size on disk (MB) | Saved vs naive | x smaller than CSV | Write s | Rewrite s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Naive (snappy, small files) | 7,200 | 0.2 MB | 1,185.5 | 0.0% | 4.46 | 40.14 | - |
| Codec only (zstd) | 7,200 | 0.1 MB | 843.0 | 28.9% | 6.27 | 43.65 | - |
| zstd + file sizing | 30 | 22.6 MB | 677.8 | 42.8% | 7.8 | 21.1 | - |
| zstd + sorted (tenant, time) | 30 | 19.9 MB | 596.6 | 49.7% | 8.86 | 46.74 | - |
| Naive, then compacted | 30 | 19.9 MB | 596.6 | 49.7% | 8.86 | 28.98 | 16.76 |
| Naive, then Z-ordered | 30 | 21.9 MB | 658.2 | 44.5% | 8.03 | 37.91 | 17.83 |

## Query latency, spark (median ms; speedup vs naive in brackets)

| Layout | q1 | q2 | q3 | q4 | q5 | geomean speedup |
|---|---:|---:|---:|---:|---:|---:|
| Naive (snappy, small files) | 2,460 (1.0x) | 140 (1.0x) | 2,835 (1.0x) | 4,200 (1.0x) | 525 (1.0x) | 1.0x |
| Codec only (zstd) | 3,176 (0.77x) | 117 (1.2x) | 3,516 (0.81x) | 5,035 (0.83x) | 544 (0.96x) | 0.9x |
| zstd + file sizing | 426 (5.77x) | 75 (1.86x) | 415 (6.82x) | 599 (7.01x) | 263 (2.0x) | 4.0x |
| zstd + sorted (tenant, time) | 216 (11.38x) | 76 (1.85x) | 415 (6.83x) | 577 (7.28x) | 306 (1.72x) | 4.48x |
| Naive, then compacted | 272 (9.04x) | 114 (1.23x) | 627 (4.52x) | 822 (5.11x) | 280 (1.88x) | 3.44x |
| Naive, then Z-ordered | 515 (4.78x) | 74 (1.9x) | 470 (6.03x) | 560 (7.5x) | 262 (2.01x) | 3.83x |

## Query latency, duckdb (median ms; speedup vs naive in brackets)

| Layout | q1 | q2 | q3 | q4 | q5 | geomean speedup |
|---|---:|---:|---:|---:|---:|---:|
| Naive (snappy, small files) | 348 (1.0x) | 18 (1.0x) | 439 (1.0x) | 478 (1.0x) | 173 (1.0x) | 1.0x |
| Codec only (zstd) | 554 (0.63x) | 26 (0.67x) | 640 (0.69x) | 1,306 (0.37x) | 201 (0.86x) | 0.62x |
| zstd + file sizing | 43 (8.08x) | 8 (2.07x) | 64 (6.8x) | 191 (2.5x) | 26 (6.6x) | 4.52x |
| zstd + sorted (tenant, time) | 8 (41.45x) | 6 (2.84x) | 61 (7.2x) | 174 (2.74x) | 25 (6.92x) | 6.94x |
| Naive, then compacted | 8 (42.99x) | 6 (2.93x) | 66 (6.66x) | 178 (2.68x) | 23 (7.39x) | 6.98x |
| Naive, then Z-ordered | 46 (7.57x) | 5 (3.74x) | 64 (6.88x) | 191 (2.5x) | 24 (7.36x) | 5.14x |

Queries:

- **q1** Point filter: one tenant: All events of one mid-sized tenant (count, revenue, distinct users).
- **q2** Time range: 6 hours: Events in a 6-hour window on one day, grouped by event type.
- **q3** Full aggregate by country: Scan every row: count, revenue and average duration per country.
- **q4** Top-N over JSON payload: Top 20 page paths by purchases, parsing the JSON payload column.
- **q5** Join with tenant dimension: Last 7 days of events joined to the tenant table, enterprise plans only.

## 1 PB extrapolation (S3 Standard storage only)

| Layout | TB if naive = 1 PB | $/month | saved $/month |
|---|---:|---:|---:|
| Naive (snappy, small files) | 1,024.0 | $22,583 | $0 |
| Codec only (zstd) | 728.1 | $16,221 | $6,362 |
| zstd + file sizing | 585.4 | $13,152 | $9,431 |
| zstd + sorted (tenant, time) | 515.3 | $11,644 | $10,939 |
| Naive, then compacted | 515.3 | $11,644 | $10,939 |
| Naive, then Z-ordered | 568.6 | $12,789 | $9,794 |

_Extrapolation, not a measurement: assumes the naive layout holds 1 PB and every other layout keeps the byte ratio measured here; S3 Standard us-east-1 tiered list price ($0.023/$0.022/$0.021 per GB-month). Ignores request, egress and compute costs._
