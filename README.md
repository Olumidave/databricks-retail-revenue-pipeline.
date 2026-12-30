%md
# Retail Revenue Leakage Pipeline (Databricks)

An end-to-end data engineering project on Databricks: raw order files in,
clean tables and a dashboard out, fully automated.

## Business problem
An online marketplace gets many orders but collects less money than expected.
Management needs to know where revenue is lost (failed payments, cancellations,
returns, slow delivery) and which customers are most valuable.

## Data
Synthetic marketplace data generated with PySpark (real company data is private).
- 5 million orders across 3 monthly batches, 200,000 customers, 2,000 products
- Deliberate real-world problems: duplicates, missing and negative quantities,
  text in numeric columns, inconsistent capitalization, future dates,
  orders from customers that don't exist
- Note: patterns in the data (e.g. payment failure rates) were designed in,
  so the findings demonstrate the pipeline, not a real company.

## Architecture
Landing files (CSV) -> Bronze (raw, Auto Loader) -> Silver (clean) -> Gold (business tables)
-> Databricks Job (daily 6am, failure alerts) -> Dashboard

Built two ways:
1. **Notebooks + Auto Loader + Jobs** (3 dependent tasks: bronze -> silver -> gold)
2. **Lakeflow Declarative Pipelines** (streaming tables, materialized views, expectations)

## Layers
| Layer | What it holds |
|-------|---------------|
| Bronze | Raw data exactly as received, plus load time and source file |
| Silver | Typed, deduplicated, standardized, validated. Bad rows go to a quarantine table with a reason |
| Gold | Revenue leakage, daily sales, payment performance, delivery performance, product profit, customer RFM segments |

## Data quality results
| Check | Result |
|-------|--------|
| Bronze rows | 5,050,150 |
| Duplicates removed | 50,150 |
| Clean Silver rows | 4,905,219 |
| Quarantined rows | 94,781 (missing quantity: 50,004, non-positive: 24,725, future date: 5,152) |
| Reconciliation check | 0 unaccounted rows |

## Incremental loading
Added a new batch of 1,010,203 orders. Auto Loader read only the new files:
bronze grew from 4,039,947 to 5,050,150 rows, and older files kept their original load time.

## Key findings
1. USSD fails 14.96%, costing ₦31,568,719,573
2. Total leakage was 15.7% of potential revenue
3. Kaduna and Kano have the highest late-delivery rate (~75%)
4. Champions customers generate 30.5% of revenue

## Tech
Databricks, PySpark, SQL, Delta Lake, Auto Loader, Lakeflow Declarative Pipelines,
Databricks Jobs, Unity Catalog, Databricks Dashboards

## How to run
1. Run `00_generate_data` to create the landing files
2. Run `01_bronze`, `02_silver`, `03_gold` (or schedule them as a Job)
3. Or deploy `pipeline/retail_pipeline.sql` as a Lakeflow pipeline
4. Add a new batch with `04_prove_new_data` and re-run

## What I would improve
- MERGE-based incremental Silver instead of full rebuild
- Alerts on data-quality thresholds
- Unit tests for transformation logic
- CI/CD deployment with Databricks Asset Bundles

## Screenshots

### Pipeline graph
![Pipeline graph](screenshots/pipeline_graph.png)

### Data quality rules
![Data quality](screenshots/data_quality_rules.png)

### Job run
![Job run](screenshots/job_run.png)

### Reconciliation
![Reconciliation](screenshots/reconciliation.png)

### Dashboard
![Dashboard](screenshots/dashboard.png)

### New data proof
![New data proof](screenshots/new_data_proof.png)
