# Stockout Radar jobs

The jobs of the Stockout Radar lakehouse: the M5 and Open-Meteo sources, the conformed dimensions
and the stockout-risk mart, as notebooks and SQL steps (`jobs/<name>/`), with their Databricks
bundle (`databricks.yml`, generated `resources/`) and Spark tests (`tests/`). The platform they run
on (the `lakehouse` wheel, Terraform, the reusable CI workflows, the design) lives in
[databricks-lakehouse-demo](https://github.com/VitorHaubold/databricks-lakehouse-demo).

## Add a job

Follow the platform's [ADDING_A_JOB.md](https://github.com/VitorHaubold/databricks-lakehouse-demo/blob/main/docs/ADDING_A_JOB.md):
a folder `jobs/<name>/` with numbered notebook and SQL steps and a `settings.yml`. Then:

```bash
uv sync --frozen
uvx --from "stockout-radar @ <wheel URL in pyproject.toml>" stockout-validate jobs
uvx --from "stockout-radar @ <wheel URL in pyproject.toml>" stockout-generate --jobs-root .
uv run pytest tests -m "not spark"     # add -m spark for the local Spark tests (Java 17)
```

`resources/` is generated: commit what `stockout-generate` writes, never edit it by hand.

## Agents

Claude Code, Cursor and VS Code read `.mcp.json`, `.cursor/mcp.json` or `.vscode/mcp.json`, which
start the platform's `stockout-context` server from the pinned wheel (needs `uv`). Its first tool,
`start_here`, lists the rules, the table graph and the other tools (`validate`, `scaffold_job`, ...).
Tools that read the workspace need a Databricks login (`DATABRICKS_CONFIG_PROFILE`).

## How it deploys

- A pull request runs `ci`: validate, `resources/` is current, tests.
- A merge to `main` runs `deploy`: staging (Terraform project stack, bundle, pipeline run, context graph).
- A `v*` tag on `main` that passed staging runs `release`: prod, after the `prod` environment is approved.

The workflows are thin: they call the platform's reusable workflows.

## The platform pin

The platform version is pinned in `platform.yml` and repeated in the workflow refs
(`@platform-vX.Y.Z`, `platform_version`), the MCP configs and `pyproject.toml`;
`tests/test_platform_pin.py` fails when they disagree. To move to a new platform release, change them
all, run `uv lock`, regenerate `resources/` and open a pull request.
