# Project 2 — Logistics & Delivery Performance Analytics (Databricks Medallion)

## Business scenario
A logistics company wants to understand why deliveries are late and where shipping costs are high. This project implements a full **Bronze → Silver → Gold Medallion Architecture** on Databricks Unity Catalog using Delta Lake tables, Databricks SQL, Databricks Asset Bundles (DABs), and GitHub Actions CI/CD across isolated `dev` and `prod` environments.

## Medallion Architecture & Environments
```text
Raw CSV Landing (Unity Catalog Volume)
   ├── dev:  /Volumes/workspace/logistics_dev/raw_data/*.csv
   └── prod: /Volumes/workspace/logistics/raw_data/*.csv
   │
   ▼  Task 1: src/ingest_bronze.py (Bronze Layer — raw + audit metadata)
Bronze Delta Tables (<catalog>.<bronze_schema>)
   ├── shipments_raw   (+ _ingested_at, _source_file)
   ├── warehouses_raw  (+ _ingested_at, _source_file)
   └── carriers_raw    (+ _ingested_at, _source_file)
   │
   ▼  Task 2: src/prepare_shipments.py (Silver Layer — validated star schema)
Silver Delta Tables (<catalog>.<silver_schema>)
   ├── shipments_clean (Fact table: delay_days, is_late, cost_per_km)
   ├── warehouses      (Dimension table)
   └── carriers        (Dimension table)
   │
   ▼  Task 3: sql/logistics_kpis.sql (Gold Layer — materialized KPI Delta tables)
Gold Delta Tables (<catalog>.<gold_schema>)
   ├── kpi_executive_summary
   ├── kpi_carrier_scorecard
   ├── kpi_warehouse_performance
   ├── kpi_destination_performance
   ├── kpi_top10_delayed_destinations
   ├── kpi_most_expensive_carriers
   └── kpi_monthly_trend
```

| Environment | Branch | Raw Volume | Bronze Schema | Silver Schema | Gold Schema |
|---|---|---|---|---|---|
| `dev` (default) | `develop` | `/Volumes/workspace/logistics_dev/raw_data` | `workspace.logistics_dev_bronze` | `workspace.logistics_dev_silver` | `workspace.logistics_dev_gold` |
| `prod` | `main` | `/Volumes/workspace/logistics/raw_data` | `workspace.logistics_bronze` | `workspace.logistics_silver` | `workspace.logistics_gold` |

## Unity Catalog Setup
Run once in Databricks SQL to provision the raw landing Volumes (the Bronze, Silver, and Gold schemas are created idempotently by the pipeline):

```sql
CREATE CATALOG IF NOT EXISTS workspace;

-- Dev landing volume
CREATE SCHEMA IF NOT EXISTS workspace.logistics_dev;
CREATE VOLUME IF NOT EXISTS workspace.logistics_dev.raw_data;

-- Prod landing volume
CREATE SCHEMA IF NOT EXISTS workspace.logistics;
CREATE VOLUME IF NOT EXISTS workspace.logistics.raw_data;
```

Upload `data/shipments.csv`, `data/warehouses.csv`, and `data/carriers.csv` into each Volume via the Databricks CLI:

```bash
for vol in logistics_dev logistics; do
  databricks fs cp data/shipments.csv  dbfs:/Volumes/workspace/$vol/raw_data/shipments.csv  --overwrite
  databricks fs cp data/warehouses.csv dbfs:/Volumes/workspace/$vol/raw_data/warehouses.csv --overwrite
  databricks fs cp data/carriers.csv   dbfs:/Volumes/workspace/$vol/raw_data/carriers.csv   --overwrite
done
```

## Business & Data Quality Rules (Silver Layer)
- **Shipment grain**: One row per `shipment_id` (unique primary key).
- **Dimensions**: `warehouse_id` must be unique in `warehouses`; `carrier` must be unique in `carriers` with non-negative `base_cost` and positive `contact_sla_hours`.
- **Measure checks**: `distance_km > 0`, `weight_kg > 0`, `shipping_cost >= 0`, `promised_days > 0`, and `actual_days >= 0`.
- **Referential integrity**: Every shipment `warehouse_id` and `carrier` must exist in the corresponding dimension table.
- **In-transit handling**: Shipments with `status = 'In Transit'` and a missing `delivery_date` are preserved (not deleted); all other statuses require a valid `delivery_date`.
- **Derived metrics**:
  - `delay_days = max(actual_days - promised_days, 0)`
  - `is_late = actual_days > promised_days`
  - `cost_per_km = shipping_cost / distance_km`

## Databricks Asset Bundle Deployment (DABs)
Bundle configuration lives in [databricks.yml](databricks.yml) and [resources/logistics_pipeline.job.yml](resources/logistics_pipeline.job.yml).

Validate, deploy, and run `dev`:
```bash
databricks bundle validate --strict -t dev --profile capstone_logistic_delivery
databricks bundle deploy -t dev --profile capstone_logistic_delivery
databricks bundle run logistics_delivery_pipeline -t dev --profile capstone_logistic_delivery
```

Validate, deploy, and run `prod`:
```bash
databricks bundle validate --strict -t prod --profile capstone_logistic_delivery
databricks bundle deploy -t prod --profile capstone_logistic_delivery
databricks bundle run logistics_delivery_pipeline -t prod --profile capstone_logistic_delivery
```

## GitHub Actions CI/CD & Required Secrets
The workflow in [.github/workflows/ci.yml](.github/workflows/ci.yml):
1. Runs `pytest` on every push and pull request to `main` and `develop`.
2. On pushes to `develop`, validates, deploys, and runs the **`dev`** Medallion pipeline (`logistics_dev_bronze` → `logistics_dev_silver` → `logistics_dev_gold`).
3. On pushes to `main`, validates, deploys, and runs the **`prod`** Medallion pipeline (`logistics_bronze` → `logistics_silver` → `logistics_gold`).

Required GitHub repository secrets (**Settings → Secrets and variables → Actions**):
- `DATABRICKS_HOST`: Workspace URL
- `DATABRICKS_TOKEN`: Databricks Service Principal or workspace access token

## Local Development & Testing
Install dependencies and run all unit tests locally without requiring a live Databricks cluster:

```bash
pip install -r requirements.txt pytest
pytest -v
```

Preview Bronze ingestion and Silver transformation locally against `data/` without writing Delta tables:

```bash
python src/ingest_bronze.py --raw-path data --dry-run
python src/prepare_shipments.py --raw-path data --dry-run
```

## Project Structure
```text
capstone_2_logistics_delivery/
├── .github/workflows/ci.yml               # CI tests + dev/prod DABs deployment
├── databricks.yml                         # Databricks Asset Bundle targets (dev/prod)
├── resources/
│   └── logistics_pipeline.job.yml         # 3-stage Medallion serverless job
├── data/                                  # Local sample/source CSVs (500+ rows each)
│   ├── carriers.csv
│   ├── shipments.csv
│   └── warehouses.csv
├── sql/
│   └── logistics_kpis.sql                 # Gold layer materialized KPI Delta tables
├── src/
│   ├── ingest_bronze.py                   # Bronze layer CSV ingestion + audit metadata
│   └── prepare_shipments.py               # Silver layer validation & star-schema writer
├── tests/
│   └── test_sources.py                    # Unit & data-contract tests
├── README.md
└── requirements.txt
```
