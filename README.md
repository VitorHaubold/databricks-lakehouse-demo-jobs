# Sample retail domain for the Databricks lakehouse platform

[![CI](https://github.com/VitorHaubold/databricks-lakehouse-demo-jobs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/VitorHaubold/databricks-lakehouse-demo-jobs/actions/workflows/ci.yml?query=branch%3Amain)

The sample domain of the [lakehouse platform](https://github.com/VitorHaubold/databricks-lakehouse-demo). It answers one question: which items risk running out of stock in which store.
The domain `sample_retail` names the schemas; the project `sample_stockout` names the jobs and robots.
It is live in staging and prod. Each job is a folder of numbered PySpark and SQL steps.

## The pipeline

| Job | Kind | What it does | Writes to |
|---|---|---|---|
| `m5` | source | Kaggle M5 retail sales: a backfill, a weekly feed, calendar and prices. Real data. | `<env>_bronze.m5`, `<env>_silver.sample_retail` |
| `open_meteo` | source | Daily weather per store from the Open-Meteo API. Real data. | `<env>_bronze.open_meteo`, `<env>_silver.sample_retail` |
| `conformed_dimensions` | conformed | Date, store, item and the SCD Type 2 price dimension `dim_item_price`. | `<env>_gold.sample_retail` |
| `stockout_risk` | mart | Sales, weather, inventory, forecast and stockout-risk facts, and the view consumers read. | `<env>_gold.stockout_risk` |

```mermaid
flowchart LR
  M5[m5] --> B[(bronze)]
  OM[open_meteo] --> B
  B --> S[(silver)] --> C[conformed_dimensions] --> G[(gold: stockout_risk)]
  S --> G
```

Inventory and purchase orders do not exist in the M5 data, so the mart simulates them. They sit in the `sim_` tables (`sim_inventory_daily`, `sim_purchase_orders`), and every simulated row carries `data_source = 'SIMULATED'`. The stockout risk is therefore a demonstration, not a measurement.

![Lineage of the weekly demand fact](docs/images/lineage.png)

## Highlights

### SCD Type 2 price dimension

`<env>_gold.sample_retail.dim_item_price` (`jobs/conformed_dimensions/04_dim_item_price.sql`) keeps the weekly sell price as one row per price version, with `effective_from`, `effective_to` and `is_current`. Each run rebuilds every version from the whole price history, then a Delta `MERGE` writes only what changed:

- `LAG` keeps a week only when its price differs from the week before; `LEAD` closes each version at the start of the next.
- The `MERGE` matches on store, item and `effective_from`, so a rerun writes nothing, and a late week splits the version around it.

```sql
lag(sell_price) OVER (
    PARTITION BY store_id, item_id
    ORDER BY week_start_date
) AS previous_price
```

### Window functions in the mart

`<env>_gold.stockout_risk.fact_item_demand_weekly` (`jobs/stockout_risk/10_fact_item_demand_weekly.sql`) holds weekly units per store and item. A week with no sales inside a series is stored as 0, so a `ROWS` frame counts weeks and not observed rows.

- `units_4w_avg` is a four-week moving average; `units_wow_change` is the change against the previous week.
- `demand_rank_in_store` is a `DENSE_RANK`; `is_latest_week` is `ROW_NUMBER() = 1`, with `wm_yr_wk` as tie-break so the flag is stable.

```sql
avg(units) OVER (
    PARTITION BY store_id, item_id
    ORDER BY week_start
    ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
) AS units_4w_avg
```

### Quality checks

The last task, `dq_checks`, runs the quality rules, compares each table with its `CREATE` statement to catch schema drift, and checks the consumer contract (`jobs/stockout_risk/contract.json`). Results go to the `ops` tables.

![Quality results](docs/images/quality.png)

## How it deploys

A pull request runs `ci` (job rules, generated `resources/` current, bundle allow-list, tests). A merge to `main` asks the platform to deploy staging and run the pipeline. A `v*` tag on a commit that passed staging deploys prod, after a reviewer approves.

This repo holds no Databricks secret; it asks the platform to deploy (a workflow dispatch with a fine-grained token). The rules are in the platform's [governance guide](https://github.com/VitorHaubold/databricks-lakehouse-demo/blob/main/docs/GOVERNANCE.md) and [runbook](https://github.com/VitorHaubold/databricks-lakehouse-demo/blob/main/docs/RUNBOOK.md). The platform release is pinned in `platform.yml`.

## Run it in dev

You need the Databricks CLI logged in to a workspace where the platform is built. Once per workspace, run `resources/dev_house.sql` in the SQL editor (it creates the dev schemas and volumes; safe to repeat). The `m5` job needs a Kaggle token in the workspace secret scope. Then, from the repo root, with the version from `platform.yml`:

```bash
databricks bundle deploy -t dev --var notification_email=<you@example.com> --var platform_version=<x.y.z>
databricks bundle run -t dev --var notification_email=<you@example.com> --var platform_version=<x.y.z> sample_stockout_pipeline
```

`resources/` is generated: after changing a job run `uv run lakehouse-generate --jobs-root .`, and `uv run lakehouse-validate jobs` before pushing.

## Adding a job

Follow the platform's [adding a job guide](https://github.com/VitorHaubold/databricks-lakehouse-demo/blob/main/docs/ADDING_A_JOB.md). Contributor rules: [AGENTS.md](AGENTS.md).

## Data sources and license

- Sales, calendar and prices: the [M5 Forecasting - Accuracy](https://www.kaggle.com/competitions/m5-forecasting-accuracy) competition on Kaggle, under its competition terms. The data is not in this repo.
- Weather: [Open-Meteo](https://open-meteo.com), under its terms of use.
- Inventory and purchase orders: simulated.
- The code is MIT licensed (see [LICENSE](LICENSE)). No data is in this repo.
