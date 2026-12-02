# AGENTS.md

This repo holds only the jobs of Stockout Radar (`jobs/`, the bundle, the tests). The platform
(the `lakehouse` wheel, Terraform, the reusable workflows) is github.com/VitorHaubold/databricks-lakehouse-demo,
pinned in `platform.yml`.

- FIRST call the `stockout-context` MCP tool `start_here` (config in `.mcp.json`): it gives the rules and the table graph.
- Never edit `resources/`: it is generated. Regenerate with `stockout-generate --jobs-root .` (see README) or Run all in `jobs/_generate`.
- Run the `validate` tool (or `stockout-validate jobs`) before committing.
- Never commit secrets or notebook output.
