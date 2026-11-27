# wd-procurement-lakehouse
A pet project on Databricks Free Edition, inspired by a Workday-ADF integration from my professional work: it’s small and illustrative, complete with CI/CD and tests.

All data is synthetic. See [PLAN.md](PLAN.md), [architecture](docs/architecture.md) and
[data model](docs/data_model.md).

## Getting started

### Prerequisites

- [uv](https://docs.astral.sh/uv/) (installs the Python version from `.python-version`)
- JDK 17 or newer, for local PySpark tests
- [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) (CI uses 1.28.0)
- A Databricks Free Edition workspace

### Local development

```bash
uv sync                      # create .venv with the package and dev tools
uv run pytest
uv run ruff check .
uv run ruff format --check .  # drop --check to apply formatting
```

`pyspark` is a dev dependency only. Databricks serverless provides Spark, and installing PySpark
there [breaks the session](https://docs.databricks.com/aws/en/compute/serverless/dependencies),
so do not move it to the runtime dependencies.

### Databricks authentication

Log in once; the CLI stores the profile in `~/.databrickscfg`, outside the repo:

```bash
databricks auth login --host https://<your-workspace-host>
```

Alternatively, set the `DATABRICKS_HOST` and `DATABRICKS_TOKEN` environment variables.
If you have several profiles, add `-p <profile>` to the commands below.

### Bundle

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

`dev` is the default target and uses the schema prefix `dev_`; `prod` uses no prefix.
The catalog defaults to `workspace`; to use another one, pass `--var="catalog=<name>"`.
The bundle has no resources yet, so a deploy only uploads the project files.

### CI

[ci.yml](.github/workflows/ci.yml) runs on every pull request: ruff, pytest and
`databricks bundle validate` for both targets. It needs the repository secrets `DATABRICKS_HOST`
and `DATABRICKS_TOKEN`.
