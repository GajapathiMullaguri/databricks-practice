# databricks-practice

A production-style retail lakehouse for learning Databricks on Free Edition.

```
generate_data -> run_pipeline -> quality_gate -> quality_ok? --true--> validate_gold (for each) --> record_run
  (files)        bronze/silver/gold                        \--false--> quality_failed ----------/
```

## Layout

| Path | Contents |
| --- | --- |
| `src/retail/` | Plain logic: data generator, schemas, quality rules, transformations |
| `src/pipeline/` | Lakeflow pipeline: thin declarations that call `retail` |
| `src/jobs/` | Thin job notebooks |
| `resources/` | Schemas, volume, pipeline, jobs, dashboard |
| `dashboards/` | AI/BI dashboard definition |
| `tests/` | Unit and local Spark tests |
| `.github/workflows/` | Test on pull request, deploy on push to master |
| `docs/LEARNING_GUIDE.md` | What to explore, with exercises |
| `Dockerfile.dev`, `docker-compose.yml` | Local test env: Python 3.11 + Java 17 + PySpark (matches CI) |

## Run it (PowerShell, from this folder)

```powershell
databricks auth login --host https://dbc-0a5d3f4c-6728.cloud.databricks.com   # once
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run retail_job -t dev
```

Use the current Databricks CLI (the deprecated pip `databricks-cli` package has no
`bundle` command). If `~/.databrickscfg` has multiple profiles for the same host,
add `--profile <name>` to every command.

The first run loads 30 days of history. Run it again to see customer changes (SCD2) and order status updates.

Dev objects are prefixed with your user, for example `dev_<you>_retail_gold`. Dev schedules are paused.

## Tests

Preferred: Docker (Python 3.11 + Java 17 + PySpark, same as CI). Runs the full
Spark test suite on Windows with no local JDK setup:

```powershell
docker compose run --rm test
```

Or natively, needs Python 3.11 and Java 17 (Spark tests are skipped if PySpark
is not installed):

```powershell
pip install -r requirements-dev.txt
pytest -q
ruff check src tests
```

## Automatic deployment

The GitHub remote is `github.com/GajapathiMullaguri/databricks-practice`
(private, default branch `master`). To enable automatic deployment:

1. Databricks: **Settings > Developer > Access tokens > Generate new token**.
2. GitHub: **Settings > Secrets and variables > Actions**, add `DATABRICKS_TOKEN`.

## Branch workflow

`master` is protected: no direct pushes. Work on a feature branch and open a
pull request into `master`; CI tests must pass before merging, and merging
to `master` deploys to the prod target.

```powershell
git checkout -b feature/my-change
# ...edit, test locally (docker compose run --rm test)...
git push -u origin feature/my-change
gh pr create --fill        # PR into master
```

Prod runs daily at 06:30 (`timezone` variable in `databricks.yml`, default UTC).

## Free Edition notes

- Serverless only, with a daily quota and at most 5 concurrent job tasks.
- One active pipeline per pipeline type, so do not run dev and prod at the same time.

## Packaging, grants, alerts

- `src/retail` + `src/pipeline` are packaged as a wheel (`retail-pipeline` in
  `pyproject.toml`). `databricks.yml` declares a `whl` artifact built at deploy
  time (`pip wheel` into `dist/`; file name must match the `version` in
  `pyproject.toml`). Serverless constraints found by deploying: Lakeflow
  pipelines reject `whl` libraries, and serverless job tasks take libraries
  via the job `environment` — so the job installs the wheel as an environment
  dependency (`resources/retail_job.yml`) while the pipeline imports the
  synced sources via `root_path` (`resources/pipeline.yml`).
- Unity Catalog grants are declared per schema in `resources/storage.yml`
  (deployer: SELECT everywhere; add a team group/service principal per
  environment — the built-in `users` group does not exist on this workspace).
- `resources/alerts.yml` defines a SQL alert on `retail_ops.run_audit` that
  fires when a run in the last 24h did not publish successfully.
- Column masks (e.g. on `email`) can't be expressed for Lakeflow-managed
  tables in bundles yet; apply with SQL after deploy — see `docs/LEARNING_GUIDE.md`.
- Deploying from GitHub Actions still uses a Databricks PAT secret
  (`DATABRICKS_TOKEN`). Prefer a service principal + OIDC federation
  (account-level IdP config, GitHub `permissions: id-token: write`); see
  `docs/LEARNING_GUIDE.md`.
