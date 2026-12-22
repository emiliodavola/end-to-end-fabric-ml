# Fabric item deployment and notebook format

> Operational reference for authoring and deploying Fabric items from Git with `fabric-cicd`.
> Complements [`architecture-decisions.md`](architecture-decisions.md) (D30) and the repository
> rules in [`../AGENTS.md`](../AGENTS.md).
>
> Verified against: fabric-cicd 1.4+, Fabric notebook item definition (REST API) and Fabric
> notebook Git integration docs; repository state reviewed 2026-12-21.
> Units: comma thousands, dot decimals. Dates are ISO (`YYYY-MM-DD`).

## 1. What `fabric-cicd` does

`fabric-cicd` reads a directory containing Fabric item definitions in the **Git representation**
and calls the Fabric REST API to create or update each item.

- **Create-or-update.** Publishing is idempotent: an existing item is updated in place.
- **Definitions, not data.** A deployed lakehouse is empty; loading it is a pipeline/notebook job.
- **Item types are explicit.** Only the types listed in `item_type_in_scope` are touched.
- **Git integration is optional.** `fabric-cicd` does not need the workspace wired to a repository;
  it uploads definitions directly.
- **Orphan deletion is separate and destructive.** `unpublish_all_orphan_items` removes items that
  exist in the workspace but not in the repository. Call it only in an explicit mode.

## 2. The notebook `.py` is Fabric's Git source format

A Git-integrated Fabric notebook is **not** an importable Python module and **not** a jupytext
`# %%` script. It is a serialization of the notebook: a header, one marker block per cell, and a
metadata block per cell. Notebooks are minimal entrypoints — parameters, imports, configuration and
top-level calls to shared `src/fabric_forecast` code — and must not declare functions or classes
(AGENTS.md rule 15, enforced by `scripts/check_conventions.py`).

```text
# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "47592d55-9a83-41a8-9b21-e1ef44264161",
# META       "default_lakehouse_name": "Example_LH",
# META       "default_lakehouse_workspace_id": "2190baad-a374-4114-addd-0dcf0533e69d"
# META     },
# META     "environment": {
# META       "environmentId": "a277ea4a-e87f-8537-4ce0-39db11d4aade",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Example_LH.Table1 LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
```

| Marker | Meaning |
|---|---|
| `# Fabric notebook source` | Required first line of the file |
| `# METADATA` + `# META {...}` | Item metadata (kernel, lakehouse, environment) or cell metadata (language, language group) |
| `# CELL ********************` | Starts a code cell |
| `# PARAMETERS CELL ********************` | Starts the parameter cell (the one a pipeline can override) |
| `# MARKDOWN ********************` | Starts a Markdown cell; its lines are prefixed with `# ` |
| `# MAGIC` | Prefix for lines of a non-Python cell (SQL, Scala, R) |

The definition part file name depends on the cell language:

| Notebook language | Definition part |
|---|---|
| PySpark / Python | `notebook-content.py` |
| Spark SQL | `notebook-content.sql` |
| Spark (Scala) | `notebook-content.scala` |
| SparkR (R) | `notebook-content.r` |

Consequences that matter:

- Editing the `.py` in a normal editor works, but the markers must survive. Dropping or reordering
  a marker changes the cell structure when Fabric reconstructs the notebook.
- Cell outputs are never written to Git. Diffs are clean; do not expect outputs in the repository.
- Local execution of the file is meaningless: the metadata comments are inert to Python, but the
  file is not the pipeline code — it is the notebook container.

## 3. Repository layout expected by `fabric-cicd`

The `repository_directory` must be the same layout the Fabric Git integration produces: one folder
per item, named `<ItemName>.<ItemType>`, plus an optional `parameter.yml` at the root.

```text
fabric/
├── Gold_Features.Notebook/
│   ├── .platform
│   └── notebook-content.py
├── Train_Model.Notebook/
│   ├── .platform
│   └── notebook-content.py
├── ML_Lakehouse.Lakehouse/
│   └── ...
├── Replay_Pipeline.DataPipeline/
│   ├── .platform
│   └── pipeline-content.json
├── ML_Runtime.Environment/
│   └── ...
└── parameter.yml
```

- The folder name supplies the **item name** and **item type**. The type must match a value of
  `item_type_in_scope` (`Notebook`, `Lakehouse`, `DataPipeline`, `Environment`, ...).
- `.platform` is the item metadata file Fabric writes. `fabric-cicd` passes it through untouched:
  it is excluded from text processing (logical-ID, parameter and workspace-ID replacement) and
  appended as a raw part.
- `parameter.yml` must sit at the **root** of `repository_directory`, not inside an item folder.
- The directory must contain **only** source-controlled items plus `parameter.yml`. Do not point it
  at the repository root.
- Fabric item definitions may be nested in workspace subfolders; the folder immediately around each
  item must still be `<ItemName>.<ItemType>`.
- Workspace folders: `fabric-cicd` creates the workspace folder hierarchy from the repository
  subfolders (supported since v0.1.13). Folder-level publish filters (`folder_path_to_include`,
  `folder_path_exclude_regex`) are experimental and mutually exclusive.

In this repository, each profile has its own root: `fabric/dataplatform/` deploys to
`ws_dataplatform_dev` (workspace folders `bronze` / `silver` / `gold` / `ops`), and
`fabric/analytics/` deploys to `ws_analytics_dev` (workspace folders `ml` / `ops`). Each root is a
separate `repository_directory` with its own `parameter.yml`.

## 4. Publishing

All `FabricWorkspace` parameters are keyword arguments.

```python
from azure.identity import AzureCliCredential
from fabric_cicd import FabricWorkspace, publish_all_items, unpublish_all_orphan_items

credential = AzureCliCredential()

workspace = FabricWorkspace(
    workspace_id="<workspace-id>",
    environment="PROD",
    repository_directory="fabric",
    item_type_in_scope=["Notebook", "Lakehouse", "Environment"],
    token_credential=credential,
)

publish_all_items(workspace)  # create-or-update every in-scope item
# unpublish_all_orphan_items(workspace)  # destructive: explicit mode only
```

- `environment` is required for parameter replacement and must match a key in `parameter.yml`.
  `fabric-cicd` skips replacements silently when the key is absent; `scripts/deploy.py` therefore
  validates that every rule in the generated `parameter.yml` defines the requested key and fails
  before publishing otherwise. `--workspace` overrides that differ from the profile that generated
  `parameter.yml` are rejected; rerun `scripts/bootstrap.py` for the target workspace instead.
  Deploy also checks the workspace identity recorded in the generated `parameter.yml` metadata:
  the recorded workspace name must match the configured workspace and the recorded workspace id
  must match the live workspace id resolved from Fabric. A stale or metadata-less file is rejected
  with a clear message to rerun `scripts/bootstrap.py`.
- `item_type_in_scope` is the blast radius. Publish the smallest set the step needs; a full
  workspace publish on every run is unnecessary and slows the loop.
- `token_credential` can be any `azure.identity` credential (`AzureCliCredential` locally, a
  service principal in CI). It is **not** the `fab auth login` session: `fabric-cicd` needs an
  azure-core `TokenCredential`. `scripts/deploy.py` uses `DefaultAzureCredential`, so authenticate
  with `az login` (in tenants without subscriptions: `az login --allow-no-subscriptions`) or with
  service-principal environment variables. On Windows, `scripts/deploy.py` prepends the default
  Azure CLI directory when `az` is not on `PATH`.

## 5. Parameterization: the lakehouse and workspace GUIDs

The notebook metadata stores **physical GUIDs** for the default lakehouse and the workspace. If the
same repository is deployed to a recreated lakehouse or another workspace, the notebook points at
the old one. `parameter.yml` rewrites those values per environment.

In this repository, `scripts/bootstrap.py` generates `fabric/<profile>/parameter.yml` (gitignored)
from the profile's `[parameterization]` block: one `default_lakehouse` rule per lakehouse/item list,
one `default_lakehouse_workspace_id` rule for every notebook, and one workspace-name rule.
`scripts/deploy.py` requires the generated file for its profile. The dataplatform profile keeps the
current behavior; the analytics profile scopes the lakehouse rule to `lh_analytics` and rewrites the
literal `ws_dataplatform_dev` with the configured `source_workspace`. The generated file uses
**static ids**, not `$items.Lakehouse...`, because the lakehouses are created by bootstrap and are
not in `repository_directory`; `fabric-cicd` resolves `$items` only for repository items.

The generated file also records its target workspace name, workspace id and generation timestamp as
leading YAML comments:

```yaml
# Generated by scripts/bootstrap.py. Do not commit: it contains environment IDs.
# workspace_name: ws_dataplatform_dev
# workspace_id: <workspace-guid>
# generated_at: 2026-12-21T12:00:00+00:00
find_replace:
  ...
```

The identity is stored in comments rather than a top-level key because `fabric-cicd` rejects
unknown top-level parameter names (`Invalid parameter name ... found in the parameter file`).
`scripts/deploy.py` parses those comments and rejects a stale file before publishing: the recorded
workspace name must match the configured workspace (profile `workspace` / `--workspace`), and the
recorded workspace id must match the live workspace id resolved from Fabric. A mismatch or missing
metadata stops the deploy with a clear message to rerun `scripts/bootstrap.py`. Rerun bootstrap
after recreating or renaming a workspace, or after changing the profile's `workspace`.

```yaml
find_replace:
  - find_value: \#\s*META\s+"default_lakehouse":\s*"([0-9a-fA-F-]{36})"
    replace_value:
      PROD: "$items.Lakehouse.ML_Lakehouse.$id"
    is_regex: "true"
    item_type: "Notebook"

  - find_value: \#\s*META\s+"default_lakehouse_workspace_id":\s*"([0-9a-fA-F-]{36})"
    replace_value:
      PROD: "$workspace.$id"
    is_regex: "true"
    item_type: "Notebook"
```

Rules and gotchas:

- **A regex `find_value` must contain a capture group, and the match must be group 1.** The
  replacement targets group 1 only; surrounding context is kept.
- Dynamic tokens resolve at publish time: `$workspace.$id` for the target workspace and
  `$items.<ItemType>.<ItemName>.$id` for an item in `repository_directory`. Bootstrap-created
  lakehouses are not in the repository, so the generated file uses static ids and reruns bootstrap
  after the workspace is recreated.
- Filters are optional (`item_type`, `item_name`, `file_path`); without a filter the rule applies
  to every text part, which is a good way to corrupt a pipeline definition. Scope every rule.
- `.platform` files are **not** parameterized.
- Notebooks attached to a lakehouse keep the original lakehouse unless this replacement is applied.
- Environments are **not** parameterized with `find_replace` and can take 20+ minutes to publish.

## 6. Constraints and gotchas

| Constraint | Consequence |
|---|---|
| `.py` and `.ipynb` are both valid definitions, but Git-integrated notebooks only support `.py` | The repository keeps `.py`; `.ipynb` is for items exported through the Get Item Definition API |
| `Resources/` is not source-controlled and is not deployed | A notebook that depends on a manually uploaded resource is hidden clickops |
| Cell outputs are not stored in Git | Expected; do not try to preserve them |
| Default lakehouse/workspace are physical IDs | Must be rewritten with `parameter.yml` (section 5) |
| Environment publishing takes 20+ minutes and ignores `find_replace` | Keep Environments out of the fast deploy loop |
| `fabric-cicd` deploys definitions, not data | A deployed lakehouse starts empty; loading is a separate job |
| Folder name is the item identity | A typo creates or updates the wrong item; the diff does not catch it |
| Publishing is create-or-update | Re-running is safe; the dangerous operation is orphan deletion |

## 7. Recommended authoring workflow

1. Create the notebook once in Fabric, attach the lakehouse/environment, and save it.
2. Connect the workspace to Git (or export the item definition) and commit it, so Fabric writes the
   `.platform` and the correctly formatted `notebook-content.py`.
3. Pull those files into `fabric/<profile>/<ItemName>.Notebook/` and edit them in the repository from then on.
4. Add the `find_replace` rules for the lakehouse and workspace IDs before the first deploy to a
   different workspace.
5. Publish with `fabric-cicd`; the workspace Git integration stays optional.

Writing the `.platform` and metadata blocks by hand is possible, but the metadata shape is easy to
get subtly wrong. Let Fabric produce the first copy.

## 8. Status in this repository and next step

- `fabric-cicd` is a runtime dependency (`pyproject.toml`).
- `fabric/dataplatform/` is the default profile root, deployed with `scripts/deploy.py`
  (`publish_all_items`, create-or-update):
  - `fabric/dataplatform/bronze/Ingest_Bronze.Notebook/`
  - `fabric/dataplatform/silver/Build_Silver.Notebook/`
  - `fabric/dataplatform/gold/Build_Gold.Notebook/`
  - `fabric/dataplatform/ops/Enable_Bronze_CDF.Notebook/`
  - `fabric/dataplatform/ops/Validate_Silver.Notebook/`
  - `fabric/dataplatform/ops/Validate_Gold.Notebook/`
  - `fabric/dataplatform/ops/Prepare_Replay.Notebook/`
  - `fabric/dataplatform/ops/Replay_Month.Notebook/`
  - `fabric/dataplatform/ops/Validate_Replay.Notebook/`
  - `fabric/dataplatform/ops/Maintenance.Notebook/`
  - `fabric/dataplatform/ops/Dataplatform_Environment.Environment/`
- `fabric/analytics/` is the consumer profile root, deployed with
  `scripts/deploy.py --profile analytics`:
  - `fabric/analytics/ml/Analytics_Smoke.Notebook/`
  - `fabric/analytics/ml/Train_Forecast.Notebook/`
  - `fabric/analytics/ml/Serve_Forecast.Notebook/`
  - `fabric/analytics/ml/Monitor_Forecast.Notebook/`
  - `fabric/analytics/ml/Forecast_Environment.Environment/`
  - `fabric/analytics/ops/Validate_Analytics.Notebook/`
  The generated `fabric/analytics/parameter.yml` scopes the notebooks to the `lh_analytics` id,
  the analytics workspace id, the `source_workspace` name, and the `Forecast_Environment` ids.
- The forecast Environment (#29) is `fabric/analytics/ml/Forecast_Environment.Environment/` with the
  pinned Nixtla stack and the `fabric_forecast` wheel. It is published with
  `scripts/deploy.py --profile analytics --types Environment` (Full mode, 20+ minutes) and is kept
  out of the fast notebook loop. The wheel is built by `uv build` and staged by `deploy.py`; it is
  gitignored.
- **MLflow items are not deployed by `fabric-cicd`.** Fabric creates `MLExperiment`/`MLModel` at the
  workspace root. `bootstrap.py` reads the profile's `[ml]` block (`folder`, `experiment`, `model`)
  and creates them in `ml/registry` or moves existing root items there automatically
  (`scripts/ml_registry.py`). Model aliases return 404 in Fabric; the training notebook uses the
  `Production` stage as the physical reference.
- **`fabric/<profile>/parameter.yml` is generated by `bootstrap.py`.** It contains the current workspace and
  lakehouse ids plus workspace name/id and generation timestamp metadata as header comments, and is
  gitignored; `scripts/deploy.py` requires it and rejects a stale file whose recorded workspace does
  not match the configured/live workspace. Rerun bootstrap after recreating or renaming the workspace.
- **`Files/_config/` is not part of `fabric-cicd`.** Bootstrap creates the directories; the bronze
  notebook reads `manifest.csv`, `ingest.json`, and `window.json` from the lakehouse
  `Files/_config/`; the silver notebooks read `silver.json` and `window.json`; gold reads
  `gold.json` and `window.json`. Upload the files with `fab cp` (see the runbook setup steps).
  `conf/window.json` is the single source for `start_month`/`end_month`; upload the same copy to
  each `_config`. Missing `window.json` makes `Ingest_Bronze`, `Build_Silver`, `Validate_Silver`,
  `Build_Gold` and `Validate_Gold` fail fast with `FileNotFoundError`, so upload it before running
  the notebooks (verified 2026-12-18: uploaded to all three lakehouses and republished the 9
  dataplatform notebooks). `Build_Gold` and `Validate_Gold` load `window.json` identically;
  validation extends the effective end month to the latest replay month in silver for its grid,
  sample-month reconciliation, expected coverage and daily replay-month check. A deployed item is
  a definition, not its runtime files.
- The same applies to `Files/reference/`: the committed TLC code and zone lookups under
  `conf/reference/` are uploaded with `fab cp` to `lh_gold/Files/reference/`; bootstrap creates the
  directory. The gold notebooks read them with the **relative** Spark path `Files/reference/...`.
- The generated `parameter.yml` has a gold rule mapping `Build_Gold` / `Validate_Gold` to the
  `lh_gold` id, and the workspace-name rule includes both gold notebooks (their code references
  `ws_dataplatform_dev.lh_silver.dbo.silver_trips`).
- In place: the analytics consumer, forecast training/registry (smoke and full-budget champion;
  `demand` v3 serving with August holdout v4 retained), hourly serving, hourly monitoring
  (`Monitor_Forecast`, `gold_monitoring`) and the completed August replay
  (`Prepare_Replay` / `Replay_Month`, ledger/watermark/clock, accelerated pass complete 2026-12-13).
  Fabric platform versions are snapshotted in `docs/fabric-versions.md`.

## 9. Troubleshooting: `PyToIPynbFailure` on deploy

Symptom from `publish_all_items`:

```text
Error Code: PyToIPynbFailure
Error Message: Convert data from py to ipynb failed. Detail:
PyToIPynb: the py format is not correct - Unsupported content # META { ...
```

The `.py` is valid Python but **not** a valid Fabric Git serialization. `PyToIPynb` is
strict about the blank-line layout even though the markers are comments. Match the layout the
service emits:

- one blank line after `# Fabric notebook source`;
- one blank line after each `# METADATA ********************` marker, before the `# META {` block;
- one blank line after each `# CELL ********************` marker, before the cell content;
- two blank lines between the last line of a cell and its trailing `# METADATA` block.

A hand-authored file that omits the blank line after `# CELL` (or the extra blank line before the
trailing metadata) is rejected even though it imports and runs.

Diagnose by fetching the canonical serialization of a working item and diffing it:

```http
POST /v1/workspaces/{workspaceId}/items/{itemId}/getDefinition
{"format": "FabricGitSource"}
```

The response is an LRO: poll the `Location` header, then `GET {location}/result`, decode the base64
`definition.parts[].payload`, and compare the marker/blank-line layout (not the code) with the
repository file. Fix the layout and redeploy.

### `definition parts with empty payload` on deploy

A `__pycache__` directory inside an item folder is published as a definition part, and the API
rejects the item with `This item type doesn't support definition parts with empty payload`. Remove
the cache or compile with `PYTHONPYCACHEPREFIX` outside the repository. `scripts/deploy.py` removes
`__pycache__` and `*.pyc` under the profile root before publishing, and `tests/test_fabric_notebooks.py`
guards the tree.

## 10. Environment items (shared wheel)

Each profile has one Environment item that publishes the `fabric_forecast` wheel as a custom
library. Both are Git items like any other, with this layout:

```text
Dataplatform_Environment.Environment/
├── .platform                          # metadata.type = "Environment"
├── Setting/
│   └── Sparkcompute.yml               # runtime_version: 2.0
└── Libraries/
    ├── PublicLibraries/
    │   └── environment.yml            # minimal pandas/numpy pins (pip section)
    └── CustomLibraries/
        └── fabric_forecast-0.1.0-py3-none-any.whl   # built, gitignored
Forecast_Environment.Environment/
├── .platform                          # metadata.type = "Environment"
├── Setting/
│   └── Sparkcompute.yml               # runtime_version: 2.0
└── Libraries/
    ├── PublicLibraries/
    │   └── environment.yml            # exact == pins (pip section)
    └── CustomLibraries/
        └── fabric_forecast-0.1.0-py3-none-any.whl   # built, gitignored
```

`environment.yml` is Fabric's public-library YAML; Python packages go under the `pip:` list.
The forecast Environment pins the full resolved closure of `conf/forecast-requirements.lock` at
the same versions (`tests/test_environment_item.py` fails if a locked package is missing,
differently pinned, or unexpectedly added). The dataplatform Environment stays lightweight and
pins only the shared pandas/numpy runtime (`tests/test_dataplatform_environment.py` guards it):

```yaml
dependencies:
  - pip:
      - numpy==2.5.5
      - pandas==2.3.3
```

`Setting/Sparkcompute.yml` selects the runtime and compute. Both workspaces are on Runtime 2.0
(Python 3.13), so both items pin `runtime_version: 2.0`. The wheel is pure Python, so its tag is
`py3-none-any` and it runs on the notebook interpreter.

Publishing is a two-phase operation handled by `fabric-cicd`: it uploads the definition to the
Environment staging area and then calls `POST .../environments/{id}/staging/publish` (Full mode).
The deploy waits for `publishDetails.state` to reach `success`; this can take 20+ minutes.
`scripts/deploy.py` logs the start and completion/failure of an Environment publish with elapsed
seconds, and refuses `--types Environment` when no `*.Environment` item folder is staged. Keep the
terminal or CI job timeout at 30+ minutes and do not interrupt the publish. Each
custom wheel must stay under the 200 MB upload limit and the 150 MB Git commit limit; do not commit
it.

`scripts/deploy.py` builds the wheel with `uv build` and stages it into every `*.Environment/`
folder under the profile root before publishing, removing old versions of the same distribution.
Publish each profile's Environment separately:

```powershell
uv run python scripts/deploy.py --profile dataplatform --types Environment
uv run python scripts/deploy.py --profile analytics --types Environment
```

### Attaching the Environment to notebooks

A notebook that must run on the shared `fabric_forecast` stack carries an `environment` block in
its serialized metadata:

```text
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
```

The generated `parameter.yml` rewrites those placeholder GUIDs. `bootstrap.py` reads
`environment_name` and `environment_items` from the profile's `[parameterization]` block and emits
two scoped rules:

- `"environmentId": "<guid>"` → `$items.Environment.<environment_name>.$id`;
- `"workspaceId": "<guid>"` → `$workspace.$id`.

The Environment must exist before the notebook is published, because `$items` resolves repository
items at publish time. Publish with `--types Environment` first, then `--types Notebook`. The rule
is scoped to `environment_items`, so it never rewrites the lakehouse workspace id.
`conf/analytics.toml` scopes the environment rule to all five analytics notebooks
(`Analytics_Smoke`, `Validate_Analytics`, `Train_Forecast`, `Serve_Forecast`,
`Monitor_Forecast`); `conf/dataplatform.toml` scopes it to all ten dataplatform notebooks and
points at `Dataplatform_Environment`.

`lh_gold` exposes `gold_predictions` through a one-time OneLake shortcut
(`Tables/dbo/gold_predictions.Shortcut`), so the consumer workspace reads
`lh_gold.dbo.gold_predictions` without copying data. Create it with `fab mklink ... --type oneLake`
(see the runbook).

## References

- Fabric notebook definition (REST): https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/notebook-definition
- Notebook source control and deployment: https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment
- fabric-cicd — Getting started: https://microsoft.github.io/fabric-cicd/latest/how_to/getting_started/
- fabric-cicd — Item types: https://microsoft.github.io/fabric-cicd/latest/reference/item_types/
- fabric-cicd — Parameterization: https://microsoft.github.io/fabric-cicd/latest/how_to/parameterization/
