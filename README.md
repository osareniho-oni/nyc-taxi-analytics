# NYC Taxi Analytics — Databricks Lakehouse

An end-to-end medallion-architecture data platform for NYC TLC taxi trip data,
built entirely on Databricks: Unity Catalog–governed Delta tables, a three-stage
batch pipeline orchestrated as a scheduled Lakeflow Job, and an auditable
star-schema gold layer ready for BI (Power BI is the planned consumer).

**One-sentence summary:** the TLC's monthly yellow/green parquet files are
ingested incrementally into a bronze layer, cleaned and enriched into silver,
and published as a conformed star schema (`fact_trips` + `dim_zone` +
`dim_date`) in gold — with every run's row-level reconciliation recorded in a
dedicated `audit` schema.

This README documents not just *what* the pipeline does, but *why* each
data and infrastructure decision was made, which alternatives were weighed,
and which tradeoffs were consciously accepted.

*Documentation built by a human engineer using AI assistance.*

---

## Repository layout

```
nyc-taxi-analytics/
├── README.md                      # this document
└── Notebooks/
    ├── 00_setup_config            # UC catalog/schemas/volume/audit tables + shared config
    ├── 01_ingest_to_bronze        # TLC CloudFront → volume → bronze Delta tables
    ├── 02_silver_transform        # clean, dedup, zone-enrich → silver tables
    └── 03_gold_publish            # conformed star schema → gold + constraint guard
```

Each stage notebook starts with `%run ./00_setup_config`, so configuration is
defined once and consumed everywhere.

## Architecture

```
                       NYC TLC (CloudFront)
                       monthly parquet: yellow/green trips
                       + taxi_zone_lookup.csv
                              │
              ┌───────────────┴────────────────┐
              │ 01_ingest_to_bronze            │  urllib download (atomic, watermark-gated)
              │ incremental, append + mergeSchema│  provenance: _ingest_run_id, _source_file_name
              ▼                                ▼
   nyctaxi_dev.bronze.{yellow,green}_trips   bronze.taxi_zone_lookup (full refresh)
              │                                │
              └───────────────┬────────────────┘
                              │
              ┌───────────────┴────────────────┐
              │ 02_silver_transform            │  null + value checks, dedup,
              │ full overwrite, idempotent      │  derived columns, zone enrichment
              ▼                                ▼
   silver.{green,yellow}_trips               silver.taxi_zones
              │                                │
              └───────────────┬────────────────┘
                              │
              ┌───────────────┴────────────────┐
              │ 03_gold_publish                │  conformed union, star schema,
              │ full overwrite, idempotent      │  constraints re-asserted after write
              ▼                                ▼
   gold.fact_trips                    gold.dim_zone, gold.dim_date

   audit.run_header + audit.stage_metrics   ← written by all three stages,
                                              keyed by a shared run_id
```

Orchestration: the **NYC Taxi Lakehouse Pipeline** job chains
ingest_bronze → silver_transform → gold_publish, scheduled twice a month
(1st and 15th, 09:00 America/New_York).

## The data

* **Fact source**: monthly `{yellow,green}_tripdata_YYYY-MM.parquet` files from
  the public TLC endpoint (`d37ci6vzurychx.cloudfront.net/trip-data`).
* **Ingest window**: January 2026 through the previous calendar month,
  computed at runtime — the pipeline never ingests the current, incomplete
  month.
* **Reference data**: `taxi+_zone_lookup.csv` (265 rows: LocationID → Borough,
  Zone, service_zone), joined onto trips for borough/zone enrichment.
* **Scale (first verified full build, Jan–Oct 2026 data)**: ~37.9M raw yellow
  rows + ~433K green rows (≈38.4M combined) in bronze; ~27.4M combined rows in
  `gold.fact_trips`; 265 zones; 310 calendar days in `dim_date`.

## Stage-by-stage design

### 00 Setup & configuration — one place for environment truth

Creates the Unity Catalog objects and defines the base configuration every
stage consumes: catalog `nyctaxi_dev`, schemas `bronze` / `silver` / `gold` /
`audit`, managed volume `bronze.taxi_raw_data`, and the audit tables.

* A single `catalog` **dropdown widget** (`nyctaxi_dev` / future `nyctaxi_prod`)
  selects the environment; stages derive all fully-qualified names from it, so
  switching dev→prod is a one-line change, and job tasks just pass the widget
  name as a parameter.
* All DDL is `IF NOT EXISTS` — the notebook is idempotent and safe to re-run.

### 01 Bronze ingestion — incremental, crash-safe, provenance-rich

Downloads TLC parquet files into the UC volume and appends new months into
  the bronze Delta tables.

* **Watermark-based incrementality**: a small JSON file
  (`_state/ingestion_watermark.json` in the volume) records which months are
  already ingested per taxi type. Already-ingested months are skipped; the
  watermark advances **only after a successful table load**, so a crashed run
  simply retries the same months next time.
* **Atomic downloads**: each file downloads to a `.tmp` path then
  `os.replace()` into place, so a failed download never leaves a partial
  parquet file. A file that landed on an earlier failed run is reused.
* **Late-publication tolerance**: TLC publishes monthly data with a lag
  (e.g. November 2026 was still 404/403 in late December). Missing months are
  skipped gracefully and picked up by the next scheduled run.
* **Schema drift**: parquet reads use `mergeSchema`, so new columns appearing
  in later months are captured as nullable rather than silently dropped. A
  column that *conflicts* with the existing Delta table still fails the load
  loudly — a deliberate fail-fast choice over silent coercion.
* **Row-level provenance**: every bronze row carries `_ingest_run_id` and
  `_source_file_name` (from the reader's `_metadata`), so any row can be
  traced to the run and file that landed it.
* **Reference data**: the zone lookup is tiny and effectively static, so it is
  simply full-refreshed each run — no watermark, always in sync.

### 02 Silver transform — cleaning, dedup, enrichment

Reads bronze, applies quality rules, and writes silver with a full overwrite
  (idempotent by construction).

* **Cleaning, in audit-visible stages**: first NULL checks (pickup/dropoff
  datetime, passenger_count), then value checks (passenger_count > 0,
  trip_distance > 0, fare_amount > 0). Rows removed at each step are counted
  *separately by reason* in `audit.stage_metrics`.
* **The passenger_count business rule** is the most consequential data
  decision: a commercial taxi trip must have at least one passenger, so rows
  with NULL or non-positive passenger_count are intentionally dropped. This
  removes roughly a quarter of yellow trips (~27%) and ~16% of green trips —
  a deliberate, quantified loss (visible in every run's stage metrics),
  chosen over imputing values, which would fabricate data.
* **Deduplication** on (VendorID, pickup_datetime, dropoff_datetime,
  PULocationID, DOLocationID) — the closest available natural trip key; one
  arbitrary copy of each duplicate is kept (duplicate volume is tiny:
  ~50 yellow rows).
* **Derived columns**: conformed `pickup_datetime` / `dropoff_datetime`
  (renamed from the lpep_*/tpep_* originals, which are kept), `trip_duration`,
  `pickup_hour`, `day_of_week` (Spark convention, 1 = Sunday).
* **Zone enrichment**: the bronze lookup is cleaned (NULL/duplicate LocationIDs
  dropped so the join can never fan out, names trimmed) into
  `silver.taxi_zones`, then joined on as pickup/dropoff borough + zone.
* **Audit only on success**: the run and stage metrics are inserted after both
  silver writes succeed; a crashed run records nothing and the next run
  refreshes silver again.

### 03 Gold publish — a conformed star schema

Publishes the analytics layer as a star schema, fully overwritten each run.

* **`fact_trips`** — one row per trip, green + yellow combined onto one
  explicit 30-column conformed list. Taxi-type-specific raw columns are
  dropped (`lpep_*`/`tpep_*` superseded by pickup/dropoff_datetime;
  `ehail_fee`/`trip_type` are green-only); `Airport_fee` is kept and stays
  NULL for green rows, so the column is shared without forcing a value. A
  `taxi_type` label column separates the services in every aggregate.
* **`dim_zone`** — promoted from `silver.taxi_zones`; LocationID is the key and
  plays both the pickup and dropoff role against the fact (role-playing
  dimension).
* **`dim_date`** — a generated calendar covering exactly the dates present in
  the data (derived from min/max pickup), so month-over-month and
  weekday/weekend analysis never recomputes date functions over a 27M-row
  fact. `day_of_week` matches the fact table's Spark convention.
* **Constraints & documentation as code**: informational PK/FK constraints
  (dim_zone_pk, dim_date_pk, fact_trips_pk, two role-playing FKs to dim_zone,
  FK to dim_date) plus NOT NULL flags and table/column comments are re-asserted
  by a guard cell after every run. This exists because an empirical finding:
  `overwriteSchema` writes are REPLACE operations that drop the replaced
  table's constraints — the guard cell makes the metadata self-healing.

## Audit & observability — reconciliation built in

Every stage appends to `audit.run_header` (run identity, timing, status,
source/target systems) and `audit.stage_metrics` (per-stage input/output/
filtered/dedup/null/DQ-removed counts plus timings). Two design points:

* **Shared run identity**: when running as job tasks, `run_id` and
  `run_timestamp` are injected via job parameters (`{{job.run_id}}`,
  `{{job.start_time.iso_datetime}}`), so all three stages of one job run share
  one `run_id` — a whole-pipeline view per run. Interactive runs generate
  their own UUID, so ad-hoc work is traceable too.
* **Row arithmetic that closes**: for each stage, input_count should equal
  output_count + null_removed + dq_removed + dedup_removed. Any drift is a bug
  signal, and the numbers make every business rule's cost visible (e.g. the
  passenger_count rule's ~27% yellow loss shows up as ~10.2M null_removed).

A Lakehouse DQ monitor observes `audit.stage_metrics` (drift/profile metric
tables live alongside it in the audit schema), and a monitoring dashboard is
available in the workspace.

## Orchestration decisions

* **Notebooks as pipeline code**: each stage is a PySpark notebook chained as a
  job task. This keeps the pipeline explicit and easy to follow — every
  transformation is plain Spark code you can run interactively cell-by-cell —
  at the cost of hand-rolled idempotency (watermarks, overwrites, guard
  cells) that a declarative framework would give you for free.
* **Schedule: 1st and 15th, 09:00 ET**, not daily. TLC publishes monthly, and
  late; running twice a month bounds pickup latency to ~2 weeks while no-op
  runs are cheap and idempotent (months already in the watermark are skipped).
* **Full overwrite downstream**: silver and gold are fully recomputed each
  run. At this scale (~38M rows; the first verified silver build
  took under two minutes) the simplicity and determinism of overwrite beats
  maintaining MERGE keys and incremental state; the tradeoff is recompute cost and the REPLACE-semantics
  constraint-dropping handled by the guard cell.

## Engineering decision log

| # | Decision | Alternatives considered | Why / accepted tradeoff |
| --- | --- | --- | --- |
| 1 | Unity Catalog as the governance spine (managed Delta tables, volumes, per-environment catalogs) | Workspace Hive tables; external locations only | Table-level lineage, constraints, comments, and a clean dev→prod switch via the catalog widget |
| 2 | Batch monthly ingestion with a JSON watermark file in the volume | Structured Streaming / Auto Loader; Delta Live Tables-style CDC | Source publishes monthly file snapshots; a watermark is the simplest correct incremental mechanism. Tradeoff: state lives outside Delta (a corrupt file = re-download, which is cheap) |
| 3 | Append + `mergeSchema` into bronze | Full bronze overwrite per run; strict schema | Keeps bronze truly raw and additive; new columns across months are captured as nullable instead of dropped. Conflicting types still fail loudly (fail-fast over silent coercion) |
| 4 | Drop rows with NULL/non-positive passenger_count (~27% yellow / ~16% green loss) | Impute passenger_count; keep rows with NULL | A commercial trip must have ≥1 passenger; imputation would fabricate data. The loss is deliberate and quantified per run in stage_metrics |
| 5 | Dedup on (VendorID, datetimes, PU/DO LocationID), arbitrary copy kept | Window-function pick of a canonical copy | Duplicate volume is negligible (~50 rows); the simplest key that identifies a trip |
| 6 | Silver/gold as full overwrite (idempotent) | MERGE/upsert incremental | Deterministic, self-healing, no merge-key maintenance. Tradeoff: full recompute each run, and overwriteSchema's REPLACE semantics drop constraints — mitigated by the gold guard cell |
| 7 | Conformed fact via explicit column list + unionByName | Keep per-type raw schemas in gold; views on top | One table for BI with a taxi_type label; type-specific columns dropped, Airport_fee shared as NULL-for-green |
| 8 | Natural keys, no surrogate keys; Type 1 dimensions | Surrogate keys; Type 2 SCD | LocationID and date are stable TLC-native keys; simpler joins for BI. Tradeoff: no history tracking in dims — fine for a snapshot analytics layer |
| 9 | Informational PK/FK constraints + comments, re-asserted after every gold write | Skip constraints; rely on convention | Constraints make the star schema discoverable in UC and enforce documentation; the guard cell compensates for REPLACE dropping them |
| 10 | Shared run_id across all job tasks via job parameters | Per-task UUIDs | One audit row-set per pipeline run enables whole-run reconciliation; interactive fallback keeps ad-hoc runs traceable |
| 11 | Audit written only after successful writes | Write start/finish records regardless | Simpler and never misleading (no half-written runs recorded). Tradeoff: failed runs are invisible in audit tables — surfaced via job run history instead |
| 12 | Zone lookup full-refreshed every run | Watermark/merge for reference data | 265 rows: refresh is trivially cheap and always in sync |
| 13 | Generated dim_date spanning actual trip dates | Fixed multi-year calendar; date functions on the fly | Exactly covers the data, no dead dates confusing counts; consistent day_of_week convention with the fact |
| 14 | Twice-monthly schedule at 09:00 ET | Daily; manual triggering | TLC publishes monthly and late; no-op runs are cheap; bounds data latency to ~2 weeks |
| 15 | Row-level provenance columns (`_ingest_run_id`, `_source_file_name`, `_silver_run_id`) | Rely on audit tables only | Any row can be traced to the exact file and run that produced it, even after reprocessing |

## Known limitations & future work

* **Bronze ingestion is at-least-once, not exactly-once**. Each run appends
  the new months to the bronze table first and advances the watermark JSON only
  after the append succeeds. A crash in that narrow window — append committed,
  watermark not yet saved — makes the next run see those months as new and
  re-append them, duplicating months in bronze. The ordering is deliberate:
  if the watermark advanced first, a crash during the load would mark months
  as ingested while their data never landed — silent data loss, a far worse
  failure mode. The risk is contained: silver's dedup key collapses a
  re-appended month back to a single copy, and the audit row counts would
  surface the anomaly; if it ever occurs, delete the affected months from
  bronze and let the next run re-ingest them.
* **Gold consumed for Power BI analytics is the next step**; the star schema
  and constraints are designed for it.
* **`nyctaxi_prod` catalog exists in the widget but nothing publishes to it
  yet** — the promotion path is: run the same notebooks with the prod catalog
  parameter.
* Full 311-style schema-drift handling (ALTER TABLE ADD COLUMN, casts) is not
  implemented; a type conflict fails the load loudly by design.

## Running the pipeline

* **As the job**: open the *NYC Taxi Lakehouse Pipeline* job and Run Now —
  all three stages share one `run_id` and appear as one reconcilable unit in
  the audit tables.
* **Interactively**: run `00_setup_config`, then the stage notebooks in order;
  interactive runs generate their own `run_id` per stage.
* **First-ever run** in a fresh workspace: `00_setup_config` creates every UC
  object idempotently, then 01 performs the full backfill from TLC.
