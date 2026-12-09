# Azure Earthquake Lakehouse

A live, incremental data pipeline on Microsoft Azure. It collects earthquake data from the public USGS API, stores it in a data lake, and cleans and models it with Databricks using the Medallion (Bronze, Silver, Gold) pattern.

> **Status:** Built and tested on an Azure free account (December 2026). The free account has ended, so the pipeline is no longer running. The code, the ADF template and screenshots of successful runs are in this repository.

## What it does

- Azure Data Factory (ADF) calls the USGS earthquake API **every hour** and saves only **new or updated** events as JSON files.
- A **watermark** (the last `updated` time that was loaded) is stored in `control/watermark.json`, so each run reads only newer data.
- Databricks loads the files into **Bronze** with Auto Loader, cleans and de-duplicates them in **Silver**, and builds a **star schema** in **Gold**.
- Event details that change over time (for example, status from `automatic` to `reviewed`) are kept as history with **SCD Type 2**.
- A Databricks **Workflows job** with 5 tasks runs the notebooks in order. Storage access uses **managed identity**, so there are no keys or passwords in the code.

## Architecture

```mermaid
flowchart LR
    A[USGS Earthquake API] --> B[Azure Data Factory<br/>hourly trigger]
    B --> C[(ADLS Gen2<br/>raw JSON files)]
    C --> D[Bronze<br/>Auto Loader to Delta]
    D --> E[Silver<br/>clean, de-duplicate, MERGE]
    E --> F[Gold<br/>star schema + SCD Type 2]
    F --> G[update_watermark task]
    G -->|watermark.json| B
```

## Tech stack

Azure Data Factory, ADLS Gen2, Azure Databricks (serverless), PySpark, Delta Lake, Unity Catalog, Databricks Workflows, Managed Identity.

## How the pipeline works

**ADF pipeline (`pl_incremental_quakes`)**

1. `Lookup` reads the watermark from `control/watermark.json`.
2. `Set variable` stores the run time.
3. `Copy data` calls the API with `updatedafter=<watermark>` and saves a new file in `raw/earthquakes/<year>/<month>/<day>/`.

**Databricks job (`job_quake_pipeline`, every 3 hours)**

| Task | Notebook | What it does |
|---|---|---|
| bronze | `02_bronze` | Auto Loader reads only new files into a Delta table (adds source file and load time) |
| silver | `03_silver` | Parses JSON with an explicit schema, converts time, applies quality rules, removes duplicates, MERGE |
| gold_star | `04_gold_star` | Builds `fact_earthquake`, `dim_date`, `dim_location` |
| goldscd2 | `05_gold_scd2` | Builds `dim_event` with SCD Type 2 |
| update_watermark | `06_update_watermark` | Writes the newest `updated` time to `control/watermark.json` |

## Data model

- `fact_earthquake`: one row per earthquake (magnitude, depth, significance, tsunami flag, latitude, longitude, keys)
- `dim_date`, `dim_location` (region taken from the place text)
- `dim_event`: SCD Type 2 (`effective_from`, `effective_to`, `is_current`) tracking place, status and magnitude type

## Results

| Check | Result |
|---|---|
| First full load file | about 6.97 MiB |
| Incremental files after the watermark was set | about 1.71 KiB and 5.91 KiB |
| Silver after de-duplication | 10,913 rows, 10,913 unique event IDs |
| Gold (first load) | fact 9,917 rows, 133 locations, 32 dates |
| Top region in the first load | Alaska, 3,456 events |
| Databricks job | 5 tasks, ran in under 10 minutes |
| ADF trigger | hourly runs succeeded |
| SCD Type 2 test | one event changed from `automatic` to `reviewed` and showed 2 rows (old closed, new current) |

## Design decisions

- **Watermark on `updated`, not on event time**, so corrections to old events are also loaded.
- **Watermark moves only after a successful load**, written by the last Databricks task. A failed run does not skip data.
- **MERGE and de-duplication** make every step safe to run again (idempotent).
- **Explicit JSON schema** in Silver, because Auto Loader reads nested JSON as text by default.
- **Managed identity and Unity Catalog** for storage access instead of keys.

## Known limitations

- Silver reads all of Bronze on every run. The result is correct because of MERGE, but runtime grows with data. A better version would process only new Bronze rows.
- ADF (hourly) and the Databricks job (every 3 hours) are separate schedulers connected through the watermark file. One main orchestrator would be cleaner.
- The watermark is a JSON file. A control table would be safer.
- Rows that fail the quality rules are dropped. A quarantine table would be better.
- `dim_event` is not yet linked to the fact table by a key.
- Region is taken from the place text, which is approximate.
- Data is small (about 10,000 events a month), so scale was not tested.

## Repository structure

```
azure-earthquake-lakehouse/
  README.md
  notebooks/     Databricks notebooks (Bronze, Silver, Gold, SCD2, watermark)
  adf/           ADF pipeline, datasets and linked services (ARM template export)
  screenshots/   Proof of successful runs
```

## How to run it yourself

1. Create a resource group and an ADLS Gen2 storage account with containers `raw`, `bronze`, `silver`, `gold`, `control`.
2. Upload `watermark.json` to `control` with a starting date, for example `{"watermark":"2026-11-01T00:00:00"}`.
3. Create an ADF factory, give its managed identity the *Storage Blob Data Contributor* role, and import the pipeline from `adf/`.
4. Create a Databricks workspace, an Access Connector, a storage credential and external locations for the containers.
5. Import the notebooks, replace the storage account name in the paths with your own, and create a job with the 5 tasks in the order above.


## Data source

[USGS Earthquake Catalog API](https://earthquake.usgs.gov/fdsnws/event/1/) (public, no API key needed).
