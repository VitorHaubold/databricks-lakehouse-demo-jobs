# AGENTS.md

This repo holds only the jobs of the sample domain `sample_retail` / project `sample_stockout`
(`jobs/`, the bundle, the tests). The platform (the `lakehouse-platform` wheel, Terraform, the
reusable and dispatched workflows) is github.com/VitorHaubold/databricks-lakehouse-demo, pinned in
`platform.yml`.

- FIRST call the `lakehouse-context` MCP tool `start_here` (config in `.mcp.json`): it gives the rules and the table graph.
- Never edit `resources/`: it is generated. Regenerate with `lakehouse-generate --jobs-root .` (see README) or Run all in `jobs/_generate`.
- Run the `validate` tool (or `lakehouse-validate jobs`) before committing.
- Never commit secrets or notebook output. This repo holds no Databricks secret.

## The job contract

A job is a folder `jobs/<name>/` with numbered notebook and SQL steps and a `settings.yml`
(`description`, `kind`, `run_after`, `schedule`; nothing else).

| kind | what it does | parameters it gets |
|---|---|---|
| `source` | loads one source into its bronze and silver | `bronze`, `silver`, `ops`, `landing` |
| `conformed` | builds the shared conformed tables | `silver`, `conformed`, `ops` |
| `mart` | builds one gold schema | `silver`, `conformed`, `gold`, `ops` |

- Each parameter is a namespace, `<catalog>.<schema>` (for example `dev_silver.sample_retail`). A job never names a catalog and never hard-codes a schema.
- Notebooks name every table from a parameter: `items = f"{silver}.items"`. SQL does the same: `CREATE TABLE IF NOT EXISTS IDENTIFIER(:silver || '.items')`, and `USE IDENTIFIER(:silver)` before unqualified statements.
- `run_after` lists table ids with a layer prefix: `silver.<t>`, `conformed.<t>`, `ops.<t>`. The platform orders the jobs from them.
- SQL views cannot use parameter markers. A view that reads another namespace must be created by a notebook step (`spark.sql(f"CREATE OR REPLACE VIEW ...")`).
- Notebooks and SQL read their parameters as widgets; never a catalog widget.

## The flow

- A pull request runs `ci` (the platform's `jobs-ci.yml`): validate, `resources/` is current, the bundle passes the platform's allow-list, tests.
- A merge to `main` runs `deploy`, which only dispatches the platform's `domain-deploy.yml`. The platform deploys staging and runs the pipeline.
- A `v*` tag on a commit that passed staging runs `release`, which dispatches `domain-release.yml`. After the reviewer approves the prod environment in the platform repo, the platform deploys prod. A prod deploy runs nothing.
- Both workflows use the `dispatch` environment, whose only secret is `PLATFORM_DISPATCH_TOKEN`.
- Work in dev from a laptop only: `databricks bundle deploy -t dev` and `bundle run -t dev`. Never deploy staging or prod from here.
