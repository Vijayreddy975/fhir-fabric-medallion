# FHIR API Ingestion – Medallion Lakehouse on Microsoft Fabric

Incremental ingestion of Patient, Encounter, Observation and Condition from the public HAPI FHIR R4 server
(`https://hapi.fhir.org/baseR4`) into a Fabric Lakehouse using Raw → Bronze → Silver → Gold layers,
orchestrated by a Fabric Data Pipeline.

## Architecture

```
HAPI FHIR API (paged Bundles, _lastUpdated per day)
        │  nb_01_ingest_raw
        ▼
RAW     Files/raw/<Resource>/load_date=YYYY-MM-DD/run_id=<id>/page_NNNN.json   (API response as-is)
        │  nb_02_raw_to_bronze
        ▼
BRONZE  bronze_<resource>   one row per resource, raw JSON + metadata (Delta, partitioned by load_date)
        │  nb_03_bronze_to_silver
        ▼
SILVER  silver_<resource>   flattened, cleaned, deduplicated, SCD Type 2 history (Delta)
        │  sql/gold_views.sql
        ▼
GOLD    gold.* views on the SQL analytics endpoint (dims, facts, summaries) → Power BI
```

Control tables: `ctl_api_call_log`, `ctl_pipeline_run_log`, `ctl_watermark`, `ctl_run_summary`.

## Repository layout

| Path | Contents |
|---|---|
| `notebooks/` | The 5 Fabric notebooks, exported as .ipynb |
| `sql/gold_views.sql` | Gold layer views |
| `config/fhir_config.json` | Runtime config, uploaded to `Files/config/` in the lakehouse |
| `pipeline/pl_fhir_medallion.json` | Pipeline definition exported from Fabric (View → Edit JSON code) |
| `docs/screenshots/` | Run evidence |

## Notebooks

| Notebook | Parameters | What it does |
|---|---|---|
| `nb_00_common` | – | Config, resource model (schemas + column mappings), HTTP session with retry, logging, watermark and SCD2 helpers. Pulled in with `%run`. |
| `nb_01_ingest_raw` | resource_type, start_date, end_date, run_id, max_pages_per_day, response_format | Loops day by day over the window, calls `/<Resource>?_lastUpdated=ge<day>&_lastUpdated=lt<day+1>&_count=100`, follows the Bundle `next` link for pagination, saves each page unchanged, logs every call, updates the watermark. |
| `nb_02_raw_to_bronze` | resource_type, run_id | Reads the run's raw pages, explodes `entry[]`, keeps the resource JSON as a string, adds metadata from the API log. Re-running the same run_id replaces that run's rows (idempotent). |
| `nb_03_bronze_to_silver` | resource_type, run_id | Parses JSON with the resource schema, flattens, trims/blanks-to-null, drops rows without id, keeps the latest version per id, hashes business columns and merges into silver with SCD2. |
| `nb_04_run_summary` | run_id | Per-resource counts for the run (API pages/entries, bronze rows, silver current/history, encounters/observations/conditions pointing to patients not loaded). |

Nothing environment-specific is hardcoded in the notebooks: URL, page size, page cap, lookback days and resource order
come from `fhir_config.json`; resource-specific logic lives in one dictionary (`RESOURCE_MODEL`), so adding a resource
means adding one entry.

## Incremental load and pagination

- Window: `start_date`..`end_date` if passed; otherwise from the stored watermark to today; first run = last 3 days.
- Each day is a separate API query, so raw data is naturally bucketed by date.
- Pagination follows `link[relation=next]` until no next link or `max_pages_per_day` is reached
  (the public server has a lot of test data; the cap keeps runs short. Hitting the cap is recorded in the run log).
- Watermark is stored per resource in `ctl_watermark`. The next run re-reads the watermark day so late updates are caught; SCD2 makes repeats harmless.

## Metadata and versioning

| Column | Where | Meaning |
|---|---|---|
| `extraction_timestamp` | bronze, silver | When the API was called for that page |
| `api_url_or_params` | bronze, silver | Full request URL including query parameters / page token |
| `api_called_at`, `file_saved_at` | ctl_api_call_log, bronze | When the API was called / when the raw file was written |
| `bronze_loaded_at`, `silver_loaded_at` | bronze, silver | When the row was written to the table |
| `run_id`, `load_date`, `page_no`, `source_file` | bronze | Lineage back to the raw file |
| `source_version_id`, `source_last_updated` | bronze, silver | FHIR `meta.versionId` / `meta.lastUpdated` |
| `record_hash` | silver | SHA-256 of business columns, used for change detection |
| `effective_from`, `effective_to`, `is_current` | silver | SCD Type 2 validity |

SCD2 rule in `scd2_merge()`:
new id → insert as current; same id with different hash → old row closed (`is_current=false`, `effective_to` = new `effective_from`) and new row inserted; same hash → no change.
Delta table history (`DESCRIBE HISTORY silver_patient`) gives a second layer of versioning at table level.

## Table relationships

```mermaid
erDiagram
    silver_patient ||--o{ silver_encounter   : "patient_id"
    silver_patient ||--o{ silver_observation : "patient_id"
    silver_patient ||--o{ silver_condition   : "patient_id"
    silver_encounter ||--o{ silver_observation : "encounter_id"
    silver_encounter ||--o{ silver_condition   : "encounter_id"
```

| Gold view | Grain | Joins |
|---|---|---|
| `gold.dim_patient` | patient | – |
| `gold.fact_encounter` | encounter | patient_id → dim_patient |
| `gold.fact_observation` | observation | patient_id → dim_patient, encounter_id → fact_encounter |
| `gold.fact_condition` | condition | patient_id → dim_patient, encounter_id → fact_encounter |
| `gold.vw_patient_summary` | patient | counts per patient |
| `gold.vw_patient_history` | patient version | SCD2 history |
| `gold.vw_load_monitor` | run × resource × day | from ctl_api_call_log |

References are extracted from FHIR references (`Patient/123` → `123`). Because each resource is pulled by its own
`_lastUpdated` window, an observation can point to a patient that was not updated in the same window; these are
counted as `orphan_patient_refs` in `ctl_run_summary` and kept (left joins in gold).

Data quality: the public test server contains invalid values (e.g. birth dates in year 1192). Birth dates outside 1900–today are set to null in silver, and unparseable values become null instead of failing the load.

## Pipeline – `pl_fhir_medallion`

Parameters: `start_date`, `end_date`, `max_pages_per_day` (20), `response_format` (json),
`resources` (["Patient","Encounter","Observation","Condition"]).

```
ForEach1 (sequential, items = resources in order Patient → Encounter → Observation → Condition)
    Ingest_Raw ──success──► Raw_To_Bronze ──success──► Bronze_To_Silver
──success──► Run_Summary
```

All notebooks receive `run_id = @pipeline().RunId`, so every log row, raw folder and bronze row of a run can be traced together.
Each stage writes Succeeded/Failed with row counts and the error text to `ctl_pipeline_run_log`.

## Setup

1. Create a workspace on the trial capacity, and a Lakehouse `Fabric_Learning`.
2. In the lakehouse, upload `config/fhir_config.json` to `Files/config/`.
3. Import the notebooks from `notebooks/` (Workspace → Import → Notebook → From this computer).
4. Open each notebook and attach `Fabric_Learning` as the default lakehouse.
5. Run `nb_01_ingest_raw` → `nb_02` → `nb_03` manually once for Patient to check, then build the pipeline (below).
6. Create pipeline `pl_fhir_medallion` as described above. `pipeline/pl_fhir_medallion.json` is the exported definition; its notebook and workspace IDs point to the original workspace, so re-select the notebooks in each activity after importing.
7. Run the pipeline. Run it again the next day (or with a later `end_date`) to see incremental loads and SCD2 versions.
8. Open the lakehouse SQL analytics endpoint → New SQL query → run `sql/gold_views.sql`.
9. Optional: Power BI report on the gold views.

## Results

Loads recorded in `ctl_api_call_log` (records received from the API):

| Run | How it was started | Window | Patient | Encounter | Observation | Condition |
|---|---|---|---|---|---|---|
| manual test | notebooks run by hand, 5 pages/day | 2026-12-02 → 2026-12-04 | 2780 | 1116 | 1389 | 1108 |
| pipeline run 1 (`e5493090…`) | start/end date given | 2026-12-01 → 2026-12-01 | 1400 | 500 | 824 | 252 |
| pipeline run 2 (`827a24bb…`) | no dates given, read from `ctl_watermark` | 2026-12-01 → 2026-12-05 | 5557 | 1954 | 5717 | 2259 |

Run 1 set the watermark to 2026-12-01. Run 2 was started with empty date parameters, picked up the watermark
and loaded through to the current day, then moved the watermark to 2026-12-05. Up to 20 pages per day were read
in both pipeline runs.

Silver after pipeline run 1:

| Resource | Inserted into silver | Silver current rows |
|---|---|---|
| Patient | 534 | 2298 |
| Encounter | 217 | 1039 |
| Observation | 301 | 1690 |
| Condition | 128 | 858 |

Records already loaded with the same content were not inserted again (same `record_hash`).

SCD2 test (simulated change in bronze, gender of patient `MOCK-P034` changed to `unknown`):

| patient_id | gender | effective_from (UTC) | effective_to (UTC) | is_current |
|---|---|---|---|---|
| MOCK-P034 | female | 2026-12-03 09:23 | 2026-12-04 07:41 | false |
| MOCK-P034 | unknown | 2026-12-04 07:41 | | true |

## Screenshots

**Pipeline run – succeeded (ForEach1 → Run_Summary)**

![Pipeline run – succeeded (ForEach1 → Run_Summary)](docs/screenshots/Screenshot%202026-12-04%20125512.png)

**Run summary (ctl_run_summary) – pipeline run vs manual load**

![Run summary (ctl_run_summary) – pipeline run vs manual load](docs/screenshots/Screenshot%202026-12-04%20125556.png)

**Stage log (ctl_pipeline_run_log) – every stage of the run**

![Stage log (ctl_pipeline_run_log) – every stage of the run](docs/screenshots/Screenshot%202026-12-04%20130024.png)

**Watermark (ctl_watermark) after the second pipeline run**

![Watermark (ctl_watermark) after the second pipeline run](docs/screenshots/Screenshot%202026-12-05%20174607.png)

**Loads per run from ctl_api_call_log – run 2 continued from the watermark**

![Loads per run from ctl_api_call_log – run 2 continued from the watermark](docs/screenshots/Screenshot%202026-12-05%20174656.png)

**SCD2 test – simulated change in bronze**

![SCD2 test – simulated change in bronze](docs/screenshots/Screenshot%202026-12-04%20131247.png)

**SCD2 result – old version closed, new version current**

![SCD2 result – old version closed, new version current](docs/screenshots/Screenshot%202026-12-04%20132130.png)

## Known limitations

- Each resource is pulled by its own `_lastUpdated` window, so some encounters/observations/conditions reference patients outside the window (`orphan_patient_refs`). They are kept; gold uses left joins.
- `max_pages_per_day` caps each day to keep runs short on the public test server.
- The public server has invalid values (e.g. birth date 1192-04-05). Birth dates outside 1900–today are set to null; unparseable values become null instead of failing the load.
- Timestamps are stored in UTC.

## Optional: XML

`response_format = "xml"` makes ingestion request `_format=xml` and store `.xml` pages (pagination reads the XML
`link` elements). XML → bronze conversion is not included yet.
