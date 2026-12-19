# CI/CD Workflow - Junior Data Engineer Guide

This guide explains [`cicd.yml`](./cicd.yml), the GitHub Actions workflow for checking this repository and deploying its Databricks Asset Bundle (DAB). It describes the workflow as currently configured; it does not change or run the workflow.

## What this workflow does

```text
Push to dev/main/prod, or manual dispatch
                    |
                    v
         validate job (Ubuntu runner)
         - install Python and Java
         - install project dev dependencies
         - Ruff lint
         - compile Python files
         - run unit tests
         - resolve dev/prod bundle target
         - validate bundle if Databricks secrets exist
                    |
        job succeeds? + output target
                    |
                    v
         deploy job (fresh Ubuntu runner)
         - check out repository again
         - install Databricks CLI again
         - deploy bundle to resolved target
```

The workflow deploys the Databricks bundle definition and synchronized project files. It does **not** run the deployed Databricks jobs.

## Triggers and target selection

### Automatic pushes

The workflow starts when commits are pushed to `dev`, `main`, or `prod`. There is no `pull_request` trigger, so opening or updating a pull request does not run this workflow by itself.

### Manual run

In GitHub, choose **Actions → cicd → Run workflow**, then select `dev` or `prod`. The input defaults to `dev`. For a manual run, the selected input takes precedence over branch-name mapping.

### Target resolution

| How it started | Selected branch or input | DAB target | Catalog from `databricks.yml` |
|---|---|---|---|
| Push | `dev` | `dev` | `ue_marketplace_lakehouse_dev` |
| Push | `main` | `prod` | `ue_marketplace_lakehouse_prod` |
| Push | `prod` | `prod` | `ue_marketplace_lakehouse_prod` |
| Manual dispatch | Selected input | Selected input | The selected target's catalog |

The target-resolution step writes the result to GitHub Actions' `GITHUB_OUTPUT`. The `validate` job exposes it as a job output, and `deploy` reads it through `needs.validate.outputs.target`. That avoids the two jobs independently choosing different targets.

The manual `prod` choice is not restricted to runs from `main` or `prod` by this workflow. A user who can manually dispatch the workflow can choose `prod` while selecting another branch/ref. Use repository permissions, branch protections, and production approval policies appropriate to your team.

## Job 1: `validate`

The `validate` job runs on a fresh `ubuntu-latest` runner. Its steps are:

1. **Checkout** - downloads the repository revision that triggered the run.
2. **Set up Python 3.11** - installs the Python version used for CI. The project declares Python `>=3.10`, but this workflow currently tests only Python 3.11.
3. **Set up Java 17** - PySpark's local test engine needs a JVM; these tests run outside Databricks.
4. **Install local package** - upgrades pip, then runs `pip install -e ".[dev]"`. Editable mode installs the repository package and the `dev` extras from [`pyproject.toml`](../../pyproject.toml), including PySpark, pytest, and Ruff.
5. **Lint reusable Python code** - runs `ruff check src data_generator tests`. This checks those folders, not the notebooks folder or this YAML workflow.
6. **Compile Python files** - runs `python -m compileall -q src data_generator tests notebooks`. This checks Python syntax without executing the files. It does not compile `.ipynb` notebook documents.
7. **Unit tests** - runs `pytest -q`. Pytest discovers the tests under `tests/`, as configured in `pyproject.toml`. The environment variables configure PySpark to use the runner's Python and disable automatic loading of unrelated pytest plugins.
8. **Install Databricks CLI** - installs the CLI using `databricks/setup-cli@main`.
9. **Resolve bundle target** - chooses the manual input when the event is `workflow_dispatch`; otherwise `main` and `prod` map to `prod`, and the other allowed push branch (`dev`) maps to `dev`.
10. **Validate Databricks bundle** - runs `databricks bundle validate --target <target>` only if both `DATABRICKS_HOST` and `DATABRICKS_TOKEN` are non-empty.

### What the tests cover

The local unit tests exercise reusable PySpark transformations, native data-quality rules, and the gold order transformation. They do not connect to a Databricks workspace, run Auto Loader, create Unity Catalog objects, or execute a Databricks job.

### Important credential behavior

The `bundle validate` **step** is conditional on both Databricks secrets being present. If either is missing, that step is skipped; the preceding lint, compile, and unit-test steps still run.

However, the `deploy` job has no equivalent secret-presence condition. A skipped validation step does not fail the `validate` job, so the deploy job can still start and attempt to authenticate and deploy. On the hosted runner, deployment will normally fail if Databricks credentials are unavailable. Configure the secrets before expecting a complete workflow run.

## Job 2: `deploy`

`deploy` has `needs: validate`, so it waits for `validate` to succeed. A failure in installation, linting, compilation, tests, target resolution, or an executed bundle validation prevents deployment.

Each GitHub Actions job receives a separate, clean runner. That is why the deploy job checks out the source and installs the Databricks CLI again. It then runs:

```bash
databricks bundle deploy --target "<resolved-target>"
```

The CLI uses `DATABRICKS_HOST` and `DATABRICKS_TOKEN` from the job environment to authenticate. Store those values as GitHub Actions repository or organization secrets; do not commit them to workflow YAML, documentation, or application code.

## What deployment changes in Databricks

The bundle configuration is in [`databricks.yml`](../../databricks.yml). It includes job resource files from `resources/*.yml`, and defines separate `dev` and `prod` targets. The selected target sets the catalog and deployment mode. The bundle root paths are separate for each target, which helps keep development and production deployments apart.

The bundle's `sync.include` list controls the project folders synchronized to the workspace, including configuration, data generator, notebooks, scripts, SQL, source code, and tests. The `.github` workflow itself is not part of that sync list.

`bundle deploy` creates or updates the bundle-managed resources, such as the Databricks jobs defined in [`resources/jobs.yml`](../../resources/jobs.yml), and synchronizes the configured project files. It does not:

- Generate landing data or upload it to a Unity Catalog volume.
- Run the one-time bootstrap job.
- Start the recurring lakehouse pipeline.
- Run gold-table maintenance.
- Trigger a Databricks job after deploying it.

Run those operational jobs separately from the Databricks Workflows UI or with an appropriate `databricks bundle run` command.

## GitHub secrets and permissions

The workflow expects these Actions secrets:

- `DATABRICKS_HOST` - the workspace URL.
- `DATABRICKS_TOKEN` - a credential accepted by the Databricks CLI.

Use an approved service identity with only the permissions needed to validate and deploy this bundle. Restrict who can change the secrets and who can push to `main`/`prod`. The workflow does not define a GitHub `environment`, required reviewers, or a production approval gate; production pushes and manual production selections can deploy automatically when validation succeeds and credentials are available.

## Running equivalent checks locally from PowerShell

From the project root, activate the project's virtual environment first, then run:

```powershell
python -m pip install -e ".[dev]"
ruff check src data_generator tests
python -m compileall -q src data_generator tests notebooks
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = "1"
$env:PYTHONPATH = "src;."
$env:PYSPARK_PYTHON = "python"
$env:PYSPARK_DRIVER_PYTHON = "python"
python -m pytest -q
```

PySpark tests require Java 17. The semicolon in the Windows `PYTHONPATH` separates paths; the workflow uses a colon because its runner is Linux. These commands reproduce the local checks, but they do not perform remote bundle validation or deployment.

To validate a bundle locally, install the Databricks CLI and authenticate using your approved local profile or environment-based credentials, then run:

```powershell
databricks bundle validate --target dev
```

Do not paste credential values into the command history or commit them to the repository.

## Current limitations and operational checks

- **Pull requests are not checked automatically.** Add a pull-request trigger only if that is the desired review policy.
- **Production is push-deployed.** Pushes to either `main` or `prod` resolve to the `prod` target.
- **Manual target and source branch are independent.** The current workflow does not restrict selecting `prod` to a protected production branch.
- **Bundle validation can be skipped while deployment still runs.** Both Databricks secrets should be configured; otherwise deployment is still attempted.
- **No job is executed after deployment.** A successful deploy means resources/files were deployed, not that ingestion or data processing completed.
- **The CLI action is referenced as `@main`.** Its behavior can change as that action's main branch changes; the workflow does not pin a specific CLI/action release.
- **CI uses one Python version.** Python 3.11 is tested, but the declared Python floor of 3.10 is not separately covered by a matrix.

## Related project files

- [`cicd.yml`](./cicd.yml) - the workflow explained here.
- [`databricks.yml`](../../databricks.yml) - DAB targets, variables, included resources, and synchronized folders.
- [`pyproject.toml`](../../pyproject.toml) - Python requirements, development dependencies, pytest, and Ruff configuration.
- [`resources/jobs.yml`](../../resources/jobs.yml) - Databricks jobs deployed by the bundle.
- [`02_TECHNICAL_SETUP_DEPLOYMENT_AND_EXECUTION_GUIDE.md`](../../docs/02_TECHNICAL_SETUP_DEPLOYMENT_AND_EXECUTION_GUIDE.md) - broader local setup, bundle deployment, and operational runbook.

