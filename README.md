# Lakehouse Cost Lab

**Live demo:** https://lakehouse-cost-lab.vercel.app · **Video walkthrough (2 min):** https://youtu.be/0akbhSvV_yk

**How much of a lakehouse bill is just file layout?** This project writes the same
25 million clickstream events into Apache Iceberg six different ways, then measures
bytes on disk, file counts and query latency (Spark and DuckDB) for each layout.

It is a small, honest, reproducible version of the problem data-platform teams
face at petabyte scale: storage and compute cost are driven as much by *how* data
is laid out (codec, file size, sort order, compaction) as by *how much* data there is.

- **PySpark + Apache Iceberg** ingestion and table maintenance (`rewrite_data_files`, `expire_snapshots`)
- **Benchmark** with Spark and DuckDB, medians over repeated runs, result-equality checks
- **Airflow 2.x DAG** with retries, SLAs and idempotent tasks; `docker compose up` runs it end to end
- **FastAPI** service with a measured-data layout recommender
- **Static dashboard** (Vite + React) that reads the committed `results/results.json`

## Results (measured)

25,000,000 events over 30 days, 5.28 GB of raw CSV. Mac mini (Apple silicon, 12
cores, 24 GB RAM, local SSD), Spark 3.5.5 local mode, Iceberg 1.7.1, DuckDB 2.0.1
(native `iceberg_scan`). Each query: 1 warm-up + 5 timed runs, median shown. Full
data: [`results/results.json`](results/results.json), tables: [`results/report.md`](results/report.md).

**Headline:** sorting + file sizing (or compacting the naive table in place)
stores the same rows in **49.7% fewer bytes** (1,186 MB to 597 MB), cuts the table
from **7,200 files to 30**, and makes the five queries **4.5x faster on Spark** and
**7.0x faster on DuckDB** (geometric mean). All layouts returned identical results.

| Layout | Files | Size | Saved | Spark geomean | DuckDB geomean | Write + rewrite |
|---|---:|---:|---:|---:|---:|---:|
| Naive (snappy, small files) | 7,200 | 1,186 MB | baseline | 1.0x | 1.0x | 40 s |
| Codec only (zstd) | 7,200 | 843 MB | 28.9% | 0.90x | 0.62x | 44 s |
| zstd + file sizing | 30 | 678 MB | 42.8% | 4.00x | 4.52x | 21 s |
| zstd + sorted (tenant, time) | 30 | 597 MB | **49.7%** | **4.48x** | 6.94x | 47 s |
| Naive, then compacted | 30 | 597 MB | **49.7%** | 3.44x | **6.98x** | 29 + 17 s |
| Naive, then Z-ordered | 30 | 658 MB | 44.5% | 3.83x | 5.14x | 38 + 18 s |

Per-query medians (ms):

| Layout | q1 point | q2 range | q3 scan | q4 top-N | q5 join |
|---|---:|---:|---:|---:|---:|
| Spark: naive | 2,460 | 140 | 2,835 | 4,200 | 525 |
| Spark: zstd + sorted | 216 | 76 | 415 | 577 | 306 |
| DuckDB: naive | 348 | 18 | 439 | 478 | 173 |
| DuckDB: zstd + sorted | 8 | 6 | 61 | 174 | 25 |

What the numbers say:

- **File layout beats codec.** zstd alone saves 29% of bytes but leaves 7,200 tiny
  files, and its slower decode made every query *slower* (0.90x Spark, 0.62x DuckDB).
  Fixing file sizing is what turns savings into speed.
- **Sorting on the filter column pays twice.** It adds 7 points of storage savings
  over file sizing alone and makes the tenant lookup (q1) 11x faster on Spark and
  41x on DuckDB, because min/max stats let readers skip most row groups.
- **Maintenance alone gets you there.** Compacting the existing naive table
  (`rewrite_data_files` sort + `expire_snapshots`, 17 s) reaches exactly the same
  597 MB as writing it well from the start.
- **Z-order is a compromise.** It wins the time-range query on DuckDB (3.7x) but
  gives up most of the tenant-lookup gain.
- **At 1 PB** (extrapolated from the measured byte ratios, S3 Standard list price,
  storage only) the naive layout would cost ~$22,600/month and the sorted/compacted
  layout ~$11,600/month: **~$10,900/month (~$131k/year) saved**.


## Architecture

```
                 Airflow DAG  (retries, SLAs, idempotent tasks, 1-slot Spark pool)
  ┌───────────────────────────────────────────────────────────────────────────────┐
  │ generate_raw → ingest_<layout> ×6 → compact_<layout> ×2 → benchmark → report │
  └───────────────────────────────────────────────────────────────────────────────┘
        │                │                     │                   │          │
        ▼                ▼                     ▼                   ▼          ▼
  numpy/pyarrow     PySpark (local)     Iceberg procedures   Spark + DuckDB  results.json
  seeded CSV   ──►  Iceberg tables  ──► rewrite_data_files ─► 5 queries ──►  report.md
  "raw zone"        (Hadoop catalog)    expire_snapshots     median of N      │
                                                                              ├─► FastAPI /recommend
                                                                              └─► web/ dashboard
```

The dashboard has the same diagram as an SVG (section "How it works").

| Path | What it is |
|---|---|
| `src/lcl/generate.py` | Deterministic synthetic clickstream generator (parallel, seeded per chunk, resumable) |
| `src/lcl/config.py` | The layout matrix: one dataclass per layout |
| `src/lcl/ingest.py` | Spark ingest per layout + Iceberg maintenance, idempotency markers, table stats |
| `src/lcl/queries.py` | The five benchmark queries (Spark SQL and DuckDB dialects) |
| `src/lcl/benchmark.py` | Timing harness: warm-up + N runs, medians, cross-layout result check |
| `src/lcl/report.py` | Builds `results/results.json` + `results/report.md`, S3 cost extrapolation |
| `src/lcl/recommend.py` | Layout recommender driven by the measured numbers |
| `api/main.py` | FastAPI: `/layouts`, `/results`, `/queries`, `/recommend` |
| `dags/lakehouse_cost_lab.py` | Airflow DAG |
| `docker-compose.yml`, `docker/Dockerfile` | Airflow (LocalExecutor + Postgres) + Spark local mode + API |
| `web/` | Static dashboard |
| `tests/` | pytest: generator determinism, idempotency, recommender, API, tiny end-to-end Spark run |

## The layouts

All six tables hold identical rows, are partitioned by `days(event_ts)` (Iceberg
hidden partitioning) and are written from the same raw CSV.

| Layout | What changes |
|---|---|
| `naive_snappy` (baseline) | 240 writer tasks receive rows in random order; each writes one file into each of the 30 day partitions (7,200 small files). Snappy, default Parquet settings. This is what many concurrent writers or an untuned streaming job leave behind. |
| `zstd` | Same small files, only the codec changes to zstd. Isolates the codec. |
| `zstd_tuned` | zstd + `WRITE DISTRIBUTED BY PARTITION`: one writer per day, one file per day. |
| `zstd_sorted` | `zstd_tuned` + `LOCALLY ORDERED BY tenant_id, event_ts`. |
| `compacted` | Written like the baseline, then repaired in place: `rewrite_data_files` (sort strategy, zstd, 512 MB target) + `expire_snapshots`. |
| `zorder` | Written like the baseline, then `rewrite_data_files` with `zorder(tenant_id, event_ts)`. |

## The queries

| id | Shape | What it does |
|---|---|---|
| q1 | Point filter | One mid-sized tenant: count, revenue, distinct users |
| q2 | Time range | A 6-hour window on one day, grouped by event type |
| q3 | Full scan aggregate | Count, revenue, avg duration per country over all rows |
| q4 | Top-N over JSON | Top 20 page paths by purchases, parsed from the JSON payload column |
| q5 | Dimension join | Last 7 days joined to the tenant table, enterprise plans only |

Every query runs once to warm up, then `--repeats` times (5 for the published
run); the median is reported and every sample is kept in `results.json`. The
benchmark hashes each query's result rows and **fails if any layout returns a
different answer**, so a layout cannot look fast by being wrong.

## How to run

Requirements: Python 3.10 to 3.12, Java 17 (Spark 3.5), ~15 GB free disk for the
default run. The Iceberg runtime jar is fetched from Maven Central on first use.

```bash
make setup                         # .venv with pyspark, duckdb, fastapi, pytest
make bench                         # 25M rows (~5.3 GB CSV): generate, ingest, compact, bench, report
make bench ROWS=2000000 REPEATS=3  # smaller and faster
make test                          # unit tests (no JVM needed)
make test-spark                    # + tiny end-to-end Spark pipeline
make api                           # http://localhost:8000/docs
make web                           # static dashboard -> web/dist
```

Every step is also a CLI command (`python -m lcl.cli generate|ingest|compact|bench|report`),
and every step is idempotent: re-running a finished step logs `skipping` and does
nothing. Data goes to `./data` (override with `LCL_DATA_DIR`).

### With Airflow

```bash
docker compose up --build
```

This starts Postgres, the Airflow scheduler and webserver (LocalExecutor) and the
API. The DAG `lakehouse_cost_lab` is scheduled `@once` and unpaused at creation, so
it runs end to end by itself on a 2M-row dataset (`LCL_ROWS=... docker compose up`
to change it). Airflow UI: http://localhost:8080 (admin / admin). Re-trigger from
the UI with params `rows`, `repeats`, `force`. The Docker run writes its results to
the `lcl-data` volume, so it never overwrites the committed `results/`.

Verified on Docker (colima, arm64): with `LCL_ROWS=500000` the run finished in
about 2.5 minutes with all 11 tasks `success`. If ports 8080/8000 are taken, set
`AIRFLOW_PORT` / `API_PORT`.

DAG design:

- **Idempotent tasks.** Each ingest/compact task writes a marker holding a
  fingerprint of its inputs (raw-data manifest + layout definition) and the Iceberg
  snapshot id it produced. A retry or re-run with the same inputs, on a table still
  at that snapshot, is a no-op. The generator works the same way per chunk, with
  atomic renames, so a crashed run resumes instead of starting over.
- **Retries** with exponential backoff, **execution timeouts**, **SLAs** with an
  `sla_miss_callback`, and a failure callback that logs task, try and log URL
  (the place to hook Slack or PagerDuty).
- **One Spark JVM at a time** via a 1-slot `spark` pool: each local-mode job
  already uses every core.
- **Small XComs only** (file counts, headline numbers); data moves through the
  filesystem/Iceberg, never through the metadata DB.

### API

```bash
curl 'localhost:8000/recommend?query_profile=point:0.6,range:0.4&storage_weight=0.3&engine=duckdb'
curl 'localhost:8000/recommend?query_profile=dashboard&ingest=streaming'
```

The recommender scores each layout as
`speedup^(1-w) × storage_ratio^w` using the *measured* latencies for the requested
query mix (presets: `dashboard`, `adhoc`, `ml_features`, `support_lookup`,
`balanced`). Layouts within 3% of the best score count as a tie, and the one that
is cheapest to build (write + maintenance seconds) wins, because the compute spent
on layout is also cost. With `ingest=streaming` only append layouts (optionally
compacted on a schedule) are considered, since small streaming appends cannot be
sorted at write time.

### Dashboard

```bash
cd web && npm ci && npm run build   # output: web/dist (static, deploy anywhere)
```

`npm run build` copies `../results/results.json` into `web/src/data/` first (the
copy is committed, so building from `web/` alone also works).

## Design decisions

**Why zstd.** At the default level 3, zstd stored this data in 29% fewer bytes than
snappy. It is not free: decoding is slower, and on the small-files table that made
queries 10 to 40% slower. Combined with proper file sizing the extra decode cost
disappears in the noise, which is why zstd is the default for every tuned layout
here. Codec is the easiest change to make but not the most important one.

**Why file sizing matters most.** 7,200 files of ~165 KB each carry a Parquet
footer, a dictionary page per column chunk and a fresh compression context each,
and every query has to plan, open and read the footer of every one. Clustering by
partition before the write (one writer per day) removes most of that. At demo
scale a day partition is ~17 to 24 MB, so "one file per day" is the right target
here; at PB scale the same rule gives 256 to 512 MB files.

**Why sort, and on what.** Sorting by `(tenant_id, event_ts)` inside each day makes
equal values adjacent, which helps dictionary and run-length encoding, and makes
Parquet min/max statistics selective so a tenant filter can skip row groups. Row
groups are 8 MB here (scaled to the data) so each file has several groups to skip.
The sort key should follow the dominant filter; Z-order is the compromise when two
columns are filtered about equally often.

**Why compaction.** Most production tables are already in the naive state because
they were written by streaming or many small jobs. `rewrite_data_files` with a sort
strategy repairs a table in place, without re-ingesting and without blocking
readers (Iceberg snapshot isolation), and `expire_snapshots` makes the savings
real by deleting the old files. In this run it ends up as small as writing the
table well in the first place.

**Why Iceberg hidden partitioning.** `days(event_ts)` lets queries filter on the
timestamp and still prune partitions, with no separate date column for users to
remember.

## Limitations

- **One machine, local SSD, not S3.** On object storage each file open costs a
  request with tens of milliseconds of latency, so the small-files penalty would be
  larger, not smaller.
- **Spark uses Iceberg's row-based Parquet reader.** The vectorized (Arrow) reader
  crashed the JVM with a SIGSEGV during C1 compilation of
  `VectorizedDictionaryEncodedParquetValuesReader` on macOS 27 / arm64 (JDK 17 and
  21), and the same JVM crash showed up on the ubuntu/x86_64 CI runner (Temurin 17).
  It is disabled by default (`LCL_ICEBERG_VECTORIZATION=false`) for the published
  run and in CI. Same reader for every layout, so
  the comparison is fair, but absolute Spark latencies are higher than they would be.
- **Warm cache.** The dataset fits in RAM and the OS page cache is warm after the
  warm-up run. Cold-cache numbers would be slower everywhere.
- **Synthetic data.** It is skewed like real product analytics, but real data with
  higher-entropy columns (UUIDs, free text) compresses less. Treat the relative
  ordering of layouts as the result, not the absolute ratios.
- **Scaled file targets.** File and row-group sizes are scaled to a 5 GB dataset.
- **The 1 PB figure is an extrapolation** of the measured byte ratios at S3 Standard
  list prices; it ignores request, egress and compute costs.
- **No Delta Lake comparison.** Left out to keep the matrix focused on layout
  rather than table format.

## Tests and CI

`pytest` covers generator determinism (byte-identical output across runs and worker
counts, crash resume), ingest/compact idempotency logic, the recommender and the
API. A Spark-marked test runs the whole pipeline on 20k rows and asserts that
re-running ingest and compaction is a no-op and that all layouts return identical
query results. GitHub Actions runs the unit tests, the tiny Spark pipeline, an
Airflow DAG-parse check and the dashboard build.

---

Built by Deepanshu Udhwani · [github.com/deepanshu1422](https://github.com/deepanshu1422)
