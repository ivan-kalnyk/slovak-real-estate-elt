# nehnutelnosti.sk ELT Pipeline

[![CI](https://github.com/ivan-kalnyk/data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ivan-kalnyk/data-pipeline/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/python-3.12-blue)
![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL-17-336791)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Incremental ELT pipeline that ingests Slovak apartment sale listings from `nehnutelnosti.sk` into PostgreSQL 17. It parses Next.js App Router React Server Components (RSC) Flight streams directly over HTTP with Scrapy and Parsel, stores stripped raw payloads in a `JSONB` Bronze table, and materializes a typed 18-column Silver table and analytical Gold SQL views through Pydantic v2 domain models.

## Architecture

```text
nehnutelnosti.sk XML sitemap + Next.js App Router HTML (self.__next_f.push)
    │
    ▼  src.spider + src.rsc_extractor + BronzeRawPipeline
┌─────────────────────────────────────────────────────────────────────────┐
│ Bronze: raw_listings (JSONB)                                            │
│ Stripped RSC payload + sitemap_lastmod, is_active, first/last_seen_at   │
└───────────────────────────────────┬─────────────────────────────────────┘
                                    │  src.transform (offline replay)
                                    ▼  parse_apartment_desc_dict -> ApartmentModel
┌─────────────────────────────────────────────────────────────────────────┐
│ Silver: apartments (18 columns, IS DISTINCT FROM batch upserts)         │
│ Validated Slovak sale apartments, 0-based floors, 3-valued has_balcony  │
└───────────────────────────────────┬─────────────────────────────────────┘
                                    │  sql/views.sql + src.quality_check
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Gold: v_apartments_deduplicated · v_district_price_summary              │
│       v_apartments_enriched (Silver + GPS, street, construction, age)   │
└─────────────────────────────────────────────────────────────────────────┘
```

| Layer | PostgreSQL Object | Role |
| :--- | :--- | :--- |
| **Bronze** | `raw_listings` | Stores unpacked Next.js RSC `advertisement` payloads (`JSONB`) with UI arrays and structured `advertiser` contact PII removed, alongside `sitemap_lastmod`, `is_active`, `first_seen_at`, `last_seen_at`, and `scraped_at`. |
| **Silver** | `apartments` | Typed 18-column table of active Slovak apartment sale listings rebuilt deterministically from `raw_listings`. Conditional `IS DISTINCT FROM` upserts avoid rewriting unchanged rows. |
| **Gold** | `v_apartments_deduplicated`, `v_district_price_summary`, `v_apartments_enriched` | Read-only SQL views providing agency-duplicate suppression, district-level median price and area aggregations, and Bronze-joined spatial/building attributes. |

### Key Design Decisions

* **Decoupled Bronze storage and offline Silver replay:** Keeping raw RSC payloads in `raw_listings` (~60 MB for ~15,000 active listings after stripping media and POI arrays) allows parsing and validation rules to be updated and re-applied across the full dataset in a few seconds (`python -m src.transform`) without re-crawling the portal.
* **Direct RSC stream parsing instead of a headless browser:** Extracting `self.__next_f.push` Flight chunks directly yields structured portal fields (`priceNum`, `unitPrice`, WGS84 coordinates, `construction`, `yearOfConstruction`, `isActive`) at standard HTTP crawl speed and memory usage.
* **Three-valued `has_balcony` (`TRUE` / `FALSE` / `NULL`):** Unmentioned balconies remain `NULL` rather than defaulting to `FALSE`, preventing downstream price regressions from conflating omitted listing text with confirmed absence of exterior space.
* **Single PostgreSQL 17 store:** At national Slovak market scale (~15k active listings), keyset pagination and `psycopg2.extras.execute_values` batch upserts run in seconds inside PostgreSQL without requiring external object storage or distributed compute.

## Quickstart (Docker Compose)

1. Create `.env` from the template:
   ```bash
   cp .env.example .env
   ```
   ```ini
   DB_HOST=127.0.0.1
   DB_PORT=5432
   DB_EXTERNAL_PORT=5432
   DB_NAME=nehnutelnosti
   DB_USER=scraper
   DB_PASSWORD=change_me
   DB_SSLMODE=disable
   ```
   If host port `5432` is already bound by a local PostgreSQL instance, set `DB_EXTERNAL_PORT` (for example, `15432`) in `.env`.

2. Start PostgreSQL 17 and build the pipeline image:
   ```bash
   docker compose up -d db
   docker compose build scraper
   ```

3. Run an incremental crawl, offline Silver rebuild, or data quality check:
   ```bash
   # Incremental sitemap crawl (Bronze ingest + automatic Silver refresh)
   docker compose run --rm scraper --speed fast

   # Smoke crawl limited to 50 new/updated URLs (disables deactivation & pruning)
   docker compose run --rm scraper --limit 50

   # Offline Bronze -> Silver rebuild (zero network requests)
   docker compose run --rm --entrypoint python scraper -m src.transform
   docker compose run --rm --entrypoint python scraper -m src.transform --exclude-reserved

   # Completeness report and SQL invariant verification
   docker compose run --rm --entrypoint python scraper -m src.quality_check
   ```

## Pipeline Stages

### 1. Incremental Crawl & RSC Extraction (`src/spider.py`, `src/rsc_extractor.py`, `src/pipelines.py`)

* `ApartmentSitemapSpider` reads `sitemap-listings-byty-predaj-slovensko.xml`.
* On startup, `BronzeRawPipeline.open_spider()` preloads `{id: COALESCE(sitemap_lastmod, scraped_at)}` from `raw_listings`, including previously rejected or inactive IDs so non-apartment listings in the sitemap are not re-fetched on subsequent runs.
* Unchanged URLs are skipped via UTC `<lastmod>` comparison. All IDs present in the current sitemap (except pages confirmed expired during the crawl) have `last_seen_at` refreshed via `touch_seen_raw_listings()`, ensuring transient HTTP or anti-bot errors do not falsely deactivate live listings.
* On full crawls (without `--limit`), listings absent from the sitemap are marked `is_active = FALSE`. Deactivation and Silver pruning are bypassed if the sitemap returns fewer than 20% of known listings or if more than 50% of crawled pages fail extraction.
* `src/rsc_extractor.py` concatenates streamed `self.__next_f.push` chunks, slices `:T<hex>,` out-of-line text entries using exact UTF-8 byte lengths, sanitizes surrogate pairs and `NUL` bytes, resolves `$ref` pointers (with typed JSON-LD fallback), detects active anti-bot challenge pages, and strips UI bloat plus structured `advertiser` contact fields (retaining only `{"type", "isPro"}`).

### 2. Domain Normalization & Validation (`src/parser.py`, `src/models.py`, `src/domain/`)

Active Bronze rows are unpacked by `parse_apartment_desc_dict()` (handling React Flight `$undefined`, `$D<iso>`, and unresolved `$ref` tokens) and validated by `ApartmentModel`:

| Concern | Portal Data Quirk | Normalization Rule | Module |
| :--- | :--- | :--- | :--- |
| **Entity & Scope Gate** | Houses, townhouses, commercial spaces, shared rooms, rentals, or foreign properties filed under apartments | Enforces `predaj` sale transaction, Slovakia WGS84 bounding box (plus Bratislava GPS spoofing check), 81 allowed district values (79 official *okresy* + `Bratislava`/`Košice` city fallbacks), and structural/text filters. Reserved listings are kept by default (`--exclude-reserved` to drop). | `src/domain/classifier.py` |
| **Section Splitting** | Neighbourhood descriptions (`"LOKALITA: pri OC Terasa"`) and agency footers pollute apartment text | Segments Slovak descriptions by section headings (`LOKALITA`, `KONTAKT`, `BYTOVÝ DOM`, etc.) while keeping bulleted specification lists intact. | `src/domain/sections.py` |
| **Interior Floor Area** | `parameters.area` rounds to integers and often sums interior area with balcony, terrace, or cellar | Recovers unrounded area from `priceNum / unitPrice`, repairs missing-decimal typos (`392` -> `39.2`) verified against unit-price bounds without truncating genuine 200+ m² lofts, and decomposes additive/subtractive interior vs. exterior breakdowns. | `src/domain/area.py` |
| **Room Count** | Category mismatches on converted layouts (`"1-izbový prerobený na 2-izbový"`) or developer ranges (`"1 až 4-izbové"`) | Word-boundary extraction with priority `title -> category_sub -> attribute -> description`; distinguishes completed conversions from hypothetical ones and defers to `category_sub` on multi-unit ranges. | `src/domain/rooms.py` |
| **Balcony & Elevator** | Chained negations (`"bez balkóna, loggie a terasy"`), corridor balconies (`"na medziposchodí"`), Košice *Terasa* borough homonym | Resolves three-valued `has_balcony` (`True` / `False` / `None`) after masking negations, area-exclusion phrases (`"výmera bez balkóna"`), planned additions, and *Terasa* toponyms. Resolves `has_elevator` from typed boolean, non-negated text, or multi-story thresholds (`total_floors >= 6`, `floor >= 5`, or new-build `total_floors >= 5`). | `src/domain/amenities.py` |
| **Floor & Condition** | Mixed Slovak `poschodie` (0-based) vs. `nadzemné podlažie` (`1. NP` = ground floor); panel flats tagged as `Novostavba` | Normalizes `Prízemie` / `na prízemí` to `0`, `Suterén` / `1. PP` to `-1`, and `k. NP` to `k - 1`. Prevents `Panelová` and pre-2005 buildings from being upgraded to `Novostavba`. | `src/domain/floor_condition.py` |
| **District & Numerics** | `"okres Bratislava II"`, `"185.000 €"`, `"cca. 65 m²"` | Strips `"okres "` prefix, normalizes Unicode dashes/spacing, and parses formatted Slovak numbers safely. | `src/domain/reference.py` |

### 3. Data Quality Verification (`src/quality_check.py`)

`python -m src.quality_check` prints Bronze/Silver/Gold row counts, per-column fill rates, `has_balcony` distribution, and top districts, then checks 6 SQL invariants (exiting with status `1` on any violation):

1. `price_per_sqm_eur` matches `ROUND(price_eur / area_sqm, 2)` within `0.05 EUR`.
2. Zero rows with `floor > total_floors`.
3. Zero rows with `total_floors <= 1`.
4. Sale `price_per_sqm_eur` within `[300, 25000]`.
5. `area_sqm` within `[10, 600]`.
6. Zero `Panelová` construction rows (joined from Bronze `raw_listings`) labeled `Novostavba` in Silver.

## Database Schema

Schema DDL lives in [`sql/init_schema.sql`](sql/init_schema.sql) and analytical views in [`sql/views.sql`](sql/views.sql).

### Silver Table: `apartments` (18 columns)

| Column | Type | Nullable | Description |
| :--- | :--- | :--- | :--- |
| `id` | `VARCHAR(32)` | `PRIMARY KEY` | Listing identifier from detail URL (`Ju...`) |
| `url` | `TEXT` | `NOT NULL` | Listing detail URL |
| `title` | `TEXT` | `NULL` | Normalized single-line listing title |
| `transaction_type` | `VARCHAR(32)` | `NULL` | Transaction type (`predaj`) |
| `category_sub` | `VARCHAR(64)` | `NULL` | Portal subcategory (`ONE_ROOM_APARTMENT`, `STUDIO_APARTMENT`, etc.) |
| `rooms_count` | `SMALLINT` | `NULL` | Resolved room count (`1..10`) |
| `price_eur` | `INTEGER` | `NULL` | Total sale price in EUR (`15,000..5,000,000`, `NULL` when `"Cena dohodou"` or out of bounds) |
| `price_per_sqm_eur` | `NUMERIC(10, 2)` | `NULL` | Recomputed unit price in EUR/m² (`ROUND(price_eur / area_sqm, 2)`) |
| `area_sqm` | `NUMERIC(8, 2)` | `NULL` | Interior floor area in m² (`10.0..600.0`) |
| `floor` | `SMALLINT` | `NULL` | 0-based floor (`-2..46`, `0` = ground floor / *prízemie*) |
| `total_floors` | `SMALLINT` | `NULL` | Total building floors (`> 1` and `>= floor`) |
| `property_condition` | `VARCHAR(64)` | `NULL` | Normalized state (`Novostavba`, `Kompletná rekonštrukcia`, `Pôvodný stav`, etc.) |
| `has_elevator` | `BOOLEAN` | `NOT NULL` | Building elevator flag (`DEFAULT FALSE`) |
| `has_balcony` | `BOOLEAN` | `NULL` | Three-valued private balcony/loggia/terrace flag (`TRUE`, `FALSE`, or `NULL`) |
| `city` | `VARCHAR(128)` | `NULL` | Municipality or borough (`Bratislava-Ružinov`, `Košice-Západ`, `Nitra`, etc.) |
| `district` | `VARCHAR(128)` | `NULL` | Slovak district without `"okres "` prefix |
| `updated_at` | `TIMESTAMPTZ` | `NULL` | Source listing update timestamp |
| `scraped_at` | `TIMESTAMPTZ` | `NOT NULL` | Last Silver insert/update timestamp (`DEFAULT NOW()`) |

### Gold Analytical Views

* **`v_apartments_deduplicated`** — Suppresses cross-agency duplicate resale ads by partitioning on `(city, rooms_count, ROUND(area_sqm), floor, price_eur)` while preserving distinct `NULL`-floor listings and multi-unit developer project inventory (`devProject`), keeping the most complete and recently updated record.
* **`v_district_price_summary`** — Aggregates `v_apartments_deduplicated` by `district` (`listings_count`, `priced_count`, `median_price_eur`, `avg_price_per_sqm_eur`, `median_area_sqm`, `median_price_per_sqm_eur`).
* **`v_apartments_enriched`** — Joins `apartments` with `raw_listings` to expose `street`, `latitude`, `longitude`, `construction`, `year_of_construction`, `is_developer_project`, `first_seen_at`, and `last_seen_at` without altering the 18-column `apartments` schema.

## CLI Reference

### `python -m src.spider`

| Option | Values | Default | Description |
| :--- | :--- | :--- | :--- |
| `--limit` | `int` | `None` | Maximum new/updated URLs to crawl (disables missing-ID deactivation and Silver pruning) |
| `--speed` | `slow`, `normal`, `fast`, `turbo` | `normal` | Concurrency profile (`4`, `6`, `12`, or `24` concurrent requests) |
| `--workers` | `int` | `None` | Explicit override for `CONCURRENT_REQUESTS` and `CONCURRENT_REQUESTS_PER_DOMAIN` |
| `--exclude-reserved` | flag | `False` | Exclude reserved (`rezervované`) listings during post-crawl Silver refresh |
| `--bronze-only` | flag | `False` | Write to `raw_listings` only and skip `src.transform` |
| `--log-level` | `DEBUG`, `INFO`, `WARNING`, `ERROR` | `INFO` | Logging verbosity |

### `python -m src.transform`

| Option | Values | Default | Description |
| :--- | :--- | :--- | :--- |
| `--exclude-reserved` | flag | `False` | Exclude reserved (`rezervované`) listings when rebuilding `apartments` |
| `--dry-run` | flag | `False` | Validate all active Bronze payloads and log rejection breakdown without writing to PostgreSQL |
| `--no-prune` | flag | `False` | Keep existing `apartments` rows that are inactive or no longer pass validation |
| `--allow-empty-prune` | flag | `False` | Allow pruning `apartments` even when `raw_listings` has zero active rows |
| `--log-level` | `DEBUG`, `INFO`, `WARNING`, `ERROR` | `INFO` | Logging verbosity |

## Local Development & Testing

```bash
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install pytest ruff mypy

# Unit tests (no database required)
pytest

# Linting and static type checks
ruff check src tests
mypy src
```

To run the end-to-end PostgreSQL 17 integration suite (`tests/test_db_integration.py`), point `DB_NAME` at a dedicated test database — `TestMedallionPostgresIntegration` truncates `raw_listings` and `apartments` during test setup:

```bash
DB_NAME=nehnutelnosti_test RUN_PG_INTEGRATION_TESTS=1 pytest
```

## Project Structure

```text
data-pipeline/
├── .github/workflows/ci.yml        # GitHub Actions: ruff, mypy, pytest + postgres:17 service
├── sql/
│   ├── init_schema.sql             # raw_listings + apartments DDL and indexes
│   └── views.sql                   # Gold analytical views
├── src/
│   ├── config.py                   # Environment / DatabaseConfig loader
│   ├── db.py                       # psycopg2 connection management and batched upserts
│   ├── rsc_extractor.py            # Next.js RSC Flight stream unpacker
│   ├── parser.py                   # Raw RSC dictionary adapter
│   ├── domain/
│   │   ├── reference.py            # Slovak districts, WGS84 bounds, numeric/floor parsers
│   │   ├── sections.py             # Slovak description section splitter
│   │   ├── rooms.py                # Room count resolution
│   │   ├── amenities.py            # Three-valued balcony and elevator resolution
│   │   ├── floor_condition.py      # 0-based floor normalization and building condition rules
│   │   ├── area.py                 # Exact area recovery and interior/exterior decomposition
│   │   └── classifier.py           # Sale/entity/geography scope validation
│   ├── models.py                   # Pydantic v2 ApartmentModel
│   ├── pipelines.py                # BronzeRawPipeline + post-crawl Silver refresh
│   ├── spider.py                   # Incremental Scrapy SitemapSpider CLI
│   ├── transform.py                # Offline Bronze -> Silver CLI
│   └── quality_check.py            # Completeness report and SQL invariant CLI
├── tests/
│   ├── test_contracts.py
│   ├── test_domain_extractors.py
│   ├── test_rsc_extractor.py
│   └── test_db_integration.py
├── .dockerignore
├── .env.example
├── Dockerfile
├── docker-compose.yml
├── LICENSE
├── pyproject.toml
└── requirements.txt
```

## License

[MIT](LICENSE)
