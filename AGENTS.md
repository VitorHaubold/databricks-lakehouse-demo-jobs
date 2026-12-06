# AGENTS.md

Instructions for any AI coding agent working in this repo. It holds only the jobs of the sample domain `sample_retail` / project `sample_stockout` (`jobs/`, the bundle, the tests). The platform (the `lakehouse-platform` wheel, Terraform, the reusable workflows) is [databricks-lakehouse-demo](https://github.com/VitorHaubold/databricks-lakehouse-demo), pinned in `platform.yml`.

- Never edit `resources/`: it is generated. Regenerate with `lakehouse-generate --jobs-root .` (see README) or Run all in `jobs/_generate`.
- Never commit secrets or notebook output. This repo holds no Databricks secret.
- Local context server: run `lakehouse-context --domain sample_retail` from the platform wheel, over stdio, and point your agent tool's MCP config at it. Call its `start_here` tool first: it gives the rules and the table graph, and its `validate` and `scaffold_job` tools help with new jobs.

## The job contract

A job is a folder `jobs/<name>/` with numbered notebook and SQL steps and a `settings.yml` (`description`, `kind`, `run_after`, `schedule`; nothing else).

| kind | what it does | parameters it gets |
|---|---|---|
| `source` | loads one source into its bronze and silver | `bronze`, `silver`, `ops`, `landing` |
| `conformed` | builds the shared conformed tables | `silver`, `conformed`, `ops` |
| `mart` | builds one gold schema | `silver`, `conformed`, `gold`, `ops` |

- Each parameter is a namespace, `<catalog>.<schema>` (for example `dev_silver.sample_retail`). A job never names a catalog and never hard-codes a schema; there is no `catalog` widget.
- Notebooks name every table from a parameter: `items = f"{silver}.items"`. SQL does the same: `CREATE TABLE IF NOT EXISTS IDENTIFIER(:silver || '.items')`, with `USE IDENTIFIER(:silver)` before unqualified statements.
- `run_after` lists table ids with a layer prefix: `silver.<t>`, `conformed.<t>`, `ops.<t>`. The platform orders the jobs from them.
- SQL views cannot hold parameter markers. A view that reads another namespace must be created by a notebook step (`spark.sql(f"CREATE OR REPLACE VIEW ...")`).

## Before you push

Run these with the platform checkout pinned in `platform.yml` (`uv run --project <platform checkout> ...`):
1. `lakehouse-validate jobs`: no violations.
2. `lakehouse-generate --jobs-root .`: no diff in `resources/`.
3. The platform's bundle guard: `python <platform checkout>/scripts/bundle_guard.py files . --domain sample_retail`.
4. The tests in `tests/`.

## Dev loop

Work in dev from a laptop only; never deploy staging or prod from here.
1. Once per workspace, run `resources/dev_house.sql` in the SQL editor (safe to repeat).
2. `databricks bundle deploy -t dev --var notification_email=<email> --var platform_version=<version in platform.yml>`, then `databricks bundle run -t dev <same --var flags> sample_stockout_pipeline`.

## The flow

- A pull request runs `ci` (the platform's `jobs-ci.yml`): validate, `resources/` is current, the bundle passes the allow-list, tests.
- A merge to `main` runs `deploy`, which dispatches the platform's `domain-deploy.yml`: the platform deploys staging and runs the pipeline.
- A `v*` tag on a commit that passed staging runs `release`, which dispatches `domain-release.yml`: the platform deploys prod after the reviewer approves. A prod deploy runs nothing.
- Both workflows use the `dispatch` environment, whose only secret is `PLATFORM_DISPATCH_TOKEN`.
