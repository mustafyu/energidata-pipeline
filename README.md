# energidata-pipeline

An end-to-end data pipeline on **Databricks Free Edition** that combines hourly **electricity spot prices** for Norwegian price area **NO3 (Mid-Norway)** with hourly **weather for Trondheim**. Built with PySpark, SQL and Delta tables in a **medallion architecture** (bronze → silver → gold), with data quality checks, a quarantine table and unit tests.

**Why this topic:** prices in the Nordic power market are set hour by hour and depend heavily on demand, which in Norway depends on the weather. Joining the two per hour is a small but realistic energy-data problem. It has real data quality pitfalls: daylight saving time, mixed time zones, duplicates and source errors.

**Scope:** 12 months (Dec 2025 – Nov 2026), 8 760 hourly rows per source.

---

## Results

From the gold tables (queries in [`sql/gold_queries.sql`](sql/gold_queries.sql)):

| Question | Answer |
|---|---|
| Are cold days more expensive? | Yes. The correlation between daily temperature and price is **−0.36**. Days below −5 °C averaged **1.35 NOK/kWh**, against **0.85** at 10 °C and above. |
| When in the day is power most expensive? | The morning peak at **08:00** (1.06 NOK/kWh on average) and the evening peak at 17:00–18:00. **04:00** is the cheapest (0.85). |
| Weekdays or weekends? | Weekends are about **19 % cheaper** (0.81 vs 1.00 NOK/kWh). |
| Most expensive hour? | 27 Nov 2026 at 08:00: **4.60 NOK/kWh**, at −6.9 °C. |

**Average price by hour of day** (`gold_price_by_hour_of_day`): a morning peak at 08:00 and an evening peak at 17:00–18:00.

![Average price by hour of day](docs/images/price_by_hour_of_day.png)

**The pipeline as a Lakeflow Job:** bronze → silver → gold, every run successful.

![Job runs in Databricks](docs/images/job_run.png)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        P["hvakosterstrommen.no<br/>NO3 prices, JSON per day"]
        W["Open-Meteo archive<br/>Trondheim weather, CSV per month"]
    end

    subgraph Local
        D["scripts/download_data.py<br/>raw files, unchanged"]
    end

    subgraph Databricks["Databricks Free Edition (Unity Catalog)"]
        V[("Volume<br/>workspace.energidata.raw")]
        B["Bronze<br/>bronze_prices<br/>bronze_weather"]
        S["Silver<br/>silver_prices<br/>silver_weather"]
        Q["silver_quarantine"]
        G["Gold<br/>gold_hourly + 3 analysis tables"]
        SQL["SQL queries"]
    end

    P --> D
    W --> D
    D -- "manual upload" --> V
    V --> B --> S --> G --> SQL
    S -. "failed rows,<br/>missing hours" .-> Q
```

The download runs locally because outbound internet from Free Edition compute is limited to a short list of trusted domains. The three notebooks run in order as a **Lakeflow Job** ([`jobs/energidata_pipeline.yml`](jobs/energidata_pipeline.yml)).

| Layer | Tables | What happens |
|---|---|---|
| **Bronze** | `bronze_prices`, `bronze_weather` | Raw files loaded as-is: every column as `STRING`, plus `source_file` and `ingested_at` |
| **Silver** | `silver_prices`, `silver_weather`, `silver_quarantine` | Typed, timestamps in UTC plus Norwegian local time, deduplicated, validated. Failing rows go to quarantine. |
| **Gold** | `gold_hourly`, `gold_price_by_hour_of_day`, `gold_daily_price_weather`, `gold_most_expensive_hours` | Prices and weather joined per hour, and analysis tables built on that |

---

## Data quality

The rules live in [`src/energidata/quality.py`](src/energidata/quality.py). A row that fails any rule is **not dropped**. It is written to `silver_quarantine` with:
- `dq_errors`: the names of every rule it failed
- `raw_record`: the original bronze values as JSON
- `source_file`

| Rule | Prices | Weather |
|---|---|---|
| Timestamp can be parsed (prices must have an explicit UTC offset) | ✓ | ✓ |
| Timestamp is exactly on the hour | ✓ | ✓ |
| Value present and plausible | NOK/kWh between −1 and 10 | temperature −50…40 °C, precipitation 0…100 mm, wind 0…75 m/s, cloud cover 0…100 % |
| Consistency | NOK ≈ EUR × exchange rate (±0.001) | – |
| One row per hour | Exact duplicates are removed. Conflicting duplicates (same hour, different values) are **all** quarantined, never guessed. | same |
| No missing hours | Hours with no row at all are added to quarantine as `missing_hour` | same |

**Checks that stop the run.** Each notebook ends with checks that fail the job instead of passing bad data on:
- **Bronze:**
  - Strict JSON parsing.
  - The weather CSV header must match exactly, including units, which catches schema drift.
  - Tables must not be empty.
- **Silver:**
  - One row per hour.
  - Tables must not be empty.
  - At most 5 % of rows may be quarantined.
- **Gold:**
  - One row per hour.
  - Exactly 24 rows in the hour-of-day table.

**Time zones and daylight saving time.**
- `hour_utc` is the single time column used for joins and deduplication.
- `local_date` and `local_hour` (Europe/Oslo) are derived from it for reporting. So the spring clock-change day has 23 hours, and on the autumn day local hour 2 appears twice, as two different UTC hours.
- The price source has a real error on the autumn day: one record's `time_end` is an hour off. The pipeline uses only `time_start`, and a test uses the real records.

**Result on the real data:** 0 rows quarantined for both sources.

---

## Tests

The transformation logic is plain PySpark in [`src/energidata/`](src/energidata/), separate from the notebooks, which only read, call and write. **55 pytest tests** run it on a local Spark session in [`tests/`](tests/). They cover:
- the 23-hour and 25-hour clock-change days, including real source records
- exact and conflicting duplicates
- missing hours
- 21 kinds of invalid value: text, NULL, NaN, Infinity, out of range, a missing UTC offset, timestamps not on the hour, NOK ≠ EUR × rate, and more
- the gold join and aggregates

The tests caught one real bug: quarantined records dropped NULL fields, which hid the reason a row was rejected.

---

## Repository layout

```
scripts/download_data.py   Download raw data (retries, rate limiting, idempotent)
notebooks/                 00_setup, 01_bronze, 02_silver, 03_gold (Databricks source format)
src/energidata/            Transformation and data quality logic (timeutils, quality, silver, gold)
tests/                     pytest tests with a local Spark session
sql/gold_queries.sql       Example questions answered on the gold tables
jobs/                      Exported Lakeflow Job definition
```

---

## How to run it

### 1. Download the data (locally)
Requires Python 3.10+ (developed on 3.12). Neither API needs a key.
```bash
python -m venv .venv
.venv\Scripts\activate                              # Windows; on macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python scripts/download_data.py                     # 365 price files + 12 weather files into data/raw/
```

The script:
- retries on rate limits (429) and server errors, waiting longer each time
- waits 0.3 s between requests
- skips files it already has, so it is safe to re-run
- writes each file atomically

### 2. Databricks Free Edition
1. **Create an account** at [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition). It's free and needs no credit card.
2. **Clone the repo:** Workspace → **Create → Git folder** → paste this repo's URL.
3. **Set up Unity Catalog:** run `notebooks/00_setup` on serverless compute. It creates the schema `workspace.energidata` and the volume `raw`.
4. **Upload the raw files:** go to Catalog → `workspace` → `energidata` → `raw`. Upload the 365 JSON files to `prices/NO3/` and the 12 CSV files to `weather/trondheim/`.
5. **Run the pipeline,** either manually (`01_bronze` → `02_silver` → `03_gold`) or as a job. For the job:
   1. Go to Jobs & Pipelines → Create → Job.
   2. Add three notebook tasks, each depending on the previous one (see [`jobs/energidata_pipeline.yml`](jobs/energidata_pipeline.yml)).
   3. Click **Run now**.
6. **Explore the results:** open the SQL editor and run [`sql/gold_queries.sql`](sql/gold_queries.sql).

Every notebook does a full refresh, so running it again gives the same result.

### 3. Run the tests (locally)
Requires Java 17+ for local Spark.
```bash
pip install -r requirements-dev.txt
python -m pytest
```

---

## Data sources and licences

| Data | Source | Licence and attribution |
|---|---|---|
| Hourly day-ahead prices, NO3 | [hvakosterstrommen.no API](https://www.hvakosterstrommen.no/strompris-api), based on [ENTSO-E](https://transparency.entsoe.eu/) data | Free and open for anyone to use. Credit requested: **Strømpriser levert av [Hva koster strømmen.no](https://www.hvakosterstrommen.no)** |
| Hourly historical weather, Trondheim (63.43° N, 10.40° E) | [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) | [CC BY 4.0](https://open-meteo.com/en/licence): **[Weather data by Open-Meteo.com](https://open-meteo.com/)**. Free tier for non-commercial use only. Based on ERA5 reanalysis: generated using Copernicus Climate Change Service information. The data has been changed in this project (filtered, typed, joined and aggregated). |

Prices exclude VAT, grid tariffs and the Norwegian electricity subsidy (strømstøtte).

---

## Limitations

- **Manual upload.** Free Edition limits outbound internet, so data is downloaded locally and uploaded to the volume by hand.
- **Full refresh.** Each run rebuilds every table. That's fine for about 17 500 rows, but not for a growing dataset.
- **No schedule.** The dataset is a fixed 12-month download, so the job is run on demand.
- **One weather point for a whole price area.** Trondheim stands in for all of NO3. The weather is reanalysis model data on a grid, not station measurements.
- **Hourly prices only.** Since 1 Oct 2025 the day-ahead market settles in 15-minute periods. The source still publishes hourly values, and doesn't document how it converts them.
- **One hour lost in the join (8 759 hours in `gold_hourly`).**
  - The price period starts at local midnight on 1 Dec 2025, which is 23:00 UTC on 30 Nov.
  - The weather was downloaded in UTC days, so that first hour has no weather.
  - The gold notebook shows this coverage gap openly.
- **Missing-hour detection has a limited window.** It only looks between the first and last hour that was received. Gaps at the very start or end of the period are not detected.

## What I would do next

- **Incremental loading.** Use Auto Loader for bronze, and Delta `MERGE` for silver instead of overwriting.
- **Scheduled daily runs.** A daily job, with the download running somewhere that has internet access, or directly in Databricks where outbound access allows it.
- **CI/CD.** Run pytest in GitHub Actions on every push, and deploy the job with Databricks Asset Bundles instead of the UI.
- **Monitoring.** Store the data quality summary as a table over time, and alert (for example with a job notification) when the quarantine share or missing hours go up.
- **More coverage.** More price areas (NO1–NO5) and several weather points per area, weighted by consumption.
