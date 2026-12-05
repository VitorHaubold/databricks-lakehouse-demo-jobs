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

_To be written: how `conformed_dimensions` keeps item prices as a slowly changing dimension (type 2),
with `valid_from`, `valid_to` and `is_current`, and how a mart joins to the version valid on the sale date._

## Window-function mart

_To be written: how `stockout_risk` uses window functions (running sums, lag, rank over a partition)
to build its demand forecast and risk score._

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
