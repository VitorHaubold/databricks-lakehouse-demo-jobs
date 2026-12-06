# Sample domain: sample_retail / sample_stockout

> **This is a sample.** It shows what a domain looks like on the
> [lakehouse platform](https://github.com/VitorHaubold/databricks-lakehouse-demo): a small retail
> story with the platform's three job kinds. The domain is called `sample_retail` and its project
> `sample_stockout` (see `platform.yml`). The platform itself has no domain of its own.

## The story

A retailer wants to know which items risk running out of stock in which store. Two sources feed it:

- `m5`: the M5 sales files (a wide backfill, a weekly feed, a calendar and prices). A `source` job.
- `open_meteo`: weather per store from the Open-Meteo API. A `source` job.
- `conformed_dimensions`: date, store and item, shared by every mart. A `conformed` job.
- `stockout_risk`: simulated inventory, a demand forecast and a stockout-risk score per item and
  store. A `mart` job. Everything simulated is labelled (`sim_` tables, `data_source = 'SIMULATED'`).

Each job is a folder `jobs/<name>/` of numbered notebook and SQL steps and a `settings.yml`. The
platform generates the Databricks jobs (`resources/`), runs them in order and checks data quality.
The layers are catalogs (`<env>_bronze`, `<env>_silver`, `<env>_gold`, `<env>_ops`); this domain owns
the schemas `sample_retail` in silver, gold and ops, and one bronze schema per source job.

## Run it in dev

You need the Databricks CLI logged in (`DATABRICKS_CONFIG_PROFILE`) and `uv`.

1. Once per workspace, create the dev schemas and volumes: open `resources/dev_house.sql` in the SQL
   editor and run it (`CREATE ... IF NOT EXISTS`, safe to repeat).
2. Deploy and run (from this folder):

   ```bash
   BUNDLE_VARS="--var notification_email=$TF_VAR_alert_email --var platform_version=$(sed -n 's/^version: //p' platform.yml)"
   databricks bundle deploy -t dev $BUNDLE_VARS
   databricks bundle run -t dev $BUNDLE_VARS sample_stockout_pipeline
   ```

3. Upload source files: `make replay SOURCE=m5 WEEK=<week> ENV=dev` lives in the platform repo for
   now (it releases one staged weekly file into the environment's landing volume).

## Change a job

Follow the platform's [ADDING_A_JOB.md](https://github.com/VitorHaubold/databricks-lakehouse-demo/blob/main/docs/ADDING_A_JOB.md)
and this repo's `AGENTS.md` (the job contract). Then:

```bash
uv sync --frozen
uv run --project <platform checkout> lakehouse-validate jobs
uv run --project <platform checkout> lakehouse-generate --jobs-root .
uv run pytest tests -m "not spark"     # add -m spark for the local Spark tests (Java 17)
```

`resources/` is generated: commit what `lakehouse-generate` writes, never edit it by hand.

## SCD Type 2 price dimension

`conformed.dim_item_price` (`jobs/conformed_dimensions/05_dim_item_price.sql`) keeps the weekly sell
price as a type 2 dimension. One row is one version of a store and item: `effective_from` is the
week the price changed, `effective_to` is the day the next version starts (exclusive; `9999-12-31`
while it is still current) and `is_current` marks that open version.

The step does not append the latest week. It rebuilds every version from the whole of
`silver.item_prices_weekly`:

1. Duplicate weeks collapse to one row (the higher price wins, so the result does not depend on
   which copy arrived last).
2. `LAG(sell_price)` over `(store, item)` ordered by `week_start_date` keeps a week only when its
   price differs from the previous week. Those weeks are the change points.
3. `LEAD(effective_from)` over the same order closes each version. The last one has no lead, so it
   stays open.

A `MERGE` then matches on `(store_id, item_id, effective_from)`. A version whose `row_hash` changed
(usually because a late week moved its `effective_to`) is updated; a new change point is inserted;
a version the rebuild no longer produces is deleted. Re-running the same silver matches every row
and writes nothing.

A week that arrives after later weeks is just another row of that history. `LAG`/`LEAD` place it
between its neighbours, so the version before it is shortened and the late week becomes its own
version when its price differs. It is not stuck on the end.

`gold.stockout_risk.fact_sales_daily` joins the version that contains the sale date:
`sales_date >= effective_from AND sales_date < effective_to`. A week with no price row is not a
gap. The previous price stays in effect until the next change. A sale before the first version has
a null price.

This is a full read of the price history on every run. That is the right size here. At a larger
volume the same shape would rebuild only the keys touched since a watermark. An empty silver table
deletes every version, which is correct only when silver really is the full history.

## Window-function mart

`gold.stockout_risk.fact_item_demand_weekly` (`jobs/stockout_risk/11_fact_item_demand_weekly.sql`)
is units per store, item and Walmart week. `dim_date` supplies the weeks. For each series the
spine runs from its first sale week through its last, and a week with no sales is stored as 0.
Without that fill, a `ROWS` frame would count observed weeks and silently skip a gap.

- `units_4w_avg` is `AVG(units) OVER (... ORDER BY week_start ROWS BETWEEN 3 PRECEDING AND CURRENT
  ROW)`. `ROWS` means four weeks, including a week of zero. The first weeks average fewer rows,
  because there is no history before the series starts.
- `units_wow_change` is `units - LAG(units)` in the same order. The first week has no previous
  week, so the change is null.
- `demand_rank_in_store` is `DENSE_RANK() OVER (PARTITION BY store_id, week_start ORDER BY units
  DESC)`. Rank 1 sold the most in that store that week. Two items with the same units share the
  rank; the next item is 2, not 3.
- `is_latest_week` is `ROW_NUMBER() ... ORDER BY week_start DESC, wm_yr_wk DESC = 1`. `week_start`
  picks the newest week. `wm_yr_wk` is only the tie-break, so the flag cannot flip between runs if
  two weeks ever shared a start date.

The demand forecast and the stockout score in the same job are ordinary aggregates (a 28-day mean
and a weekday factor), not these windows. A run with no sales, including a fresh environment whose
weekly feed was never released and whose backfill has not landed, leaves the fact empty and the
mart's checks succeed: there is nothing to compare. `dq_checks` then only checks that the tables
match what the code declares.

## Agents

Claude Code, Cursor and VS Code read `.mcp.json`, `.cursor/mcp.json` or `.vscode/mcp.json`, which
start the platform's `lakehouse-context --domain sample_retail` from the pinned wheel (needs `uv`
and a Databricks CLI login). It runs on your laptop over stdio, reads the workspace as you and
serves the rules and the table graph of your working copy. The first tool, `start_here`, lists them.

## How it deploys

- A pull request runs `ci`: validate, `resources/` is current, the bundle passes the platform's allow-list, tests.
- A merge to `main` runs `deploy`, which dispatches the platform's `domain-deploy.yml`: it deploys staging and runs the pipeline.
- A `v*` tag on a commit that passed staging runs `release`, which dispatches `domain-release.yml`: prod, after the reviewer approves.

This repo holds no Databricks secret; the `dispatch` environment holds only `PLATFORM_DISPATCH_TOKEN`.

## The platform pin

The platform version is pinned in `platform.yml` and repeated in the `ci.yml` ref, the MCP configs,
`pyproject.toml` and `jobs/_generate.ipynb`; `tests/test_platform_pin.py` fails when they disagree.
To move to a new release, change them all, run `uv lock`, regenerate `resources/` and open a pull request.
