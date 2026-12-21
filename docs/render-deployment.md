# Render deployment runbook — external forecast dashboard

Reproducible, field-by-field procedure to deploy `app/streamlit_app.py` as a **Render free
Docker web service** from `render.yaml` with live Fabric SQL access (Forecast / Accuracy /
Monitoring views) and GitHub Actions deploys of the exact `main` commit.

- Hosting decision: [issue #87](https://github.com/emiliodavola/end-to-end-fabric-ml/issues/87);
  D13 addendum in `docs/architecture-decisions.md`.
- Current deployment fix history: #89/#90 (Render CLI archive binary name), #91 (this runbook),
  #78 (Hugging Face Spaces, paused), #194 (Render image includes the shared `fabric_forecast`
  package), #197 (superseded-commit rollback guard and deploy-scoped readiness verification).

## 1. Architecture and moving parts

```text
GitHub main push / workflow_dispatch
  -> .github/workflows/deploy-render.yml (GitHub Actions, pinned Render CLI v2.44.0 + SHA256SUMS)
  -> Render CLI `render deploys create <srv-id> --wait --confirm --commit <GITHUB_SHA>`
  -> Render free Docker web service `fabric-forecast-dashboard` (render.yaml)
       builds root Dockerfile (Python 3.12-slim pinned by digest, ODBC Driver 18 pinned by package version, checksum-verified uv, locked app group, shared `src/fabric_forecast` package on `PYTHONPATH=/app/src`)
       runs Streamlit on 0.0.0.0:${PORT:-8501}, health check /_stcore/health
  -> Fabric SQL endpoints (TDS 1433) using Azure service principal env vars
       lh_analytics (ws_analytics_dev): gold_predictions, gold_monitoring, forecast_watermark
       lh_gold (ws_dataplatform_dev): gold_demand_hourly, gold_predictions shortcut
```

The Docker build inputs are pinned for reproducibility: the `python:3.12-slim-bookworm` base image
by digest (Dependabot's `docker` ecosystem updates it), `msodbcsql18` by the
`MSODBCSQL18_VERSION` build argument against the Microsoft Debian 12 repository, and `uv` by
`UV_SHA256` over the `linux/amd64` release archive used by Render. `hatchling` is pinned in
`pyproject.toml`, and the `app` dependency group uses lower bounds equal to the tested versions in
`uv.lock`. The app-only sync skips the project install (which would add `fabric-cicd`); the image
explicitly copies `src/fabric_forecast` and sets `PYTHONPATH=/app/src` because
`scripts/dashboard.py` imports `fabric_forecast.intervals`. If Microsoft removes the pinned ODBC
package version from its repository, update
`MSODBCSQL18_VERSION` from the repository `Packages` index; Debian packages come from the
digest-pinned base image plus `apt-get update`.

There are **two separate credential sets**; do not mix them:

| Set | Consumed by | Stored in |
| --- | --- | --- |
| `RENDER_API_KEY`, `RENDER_SERVICE_ID` | GitHub Actions workflow | GitHub repository secrets |
| `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `FABRIC_SQL_SERVER`, `FABRIC_GOLD_SQL_SERVER` | Running Streamlit container | Render service environment (entered as `sync: false` during the one-time Blueprint approval) |

Never commit any credential, client secret value, `.env`, or `.streamlit/secrets.toml`.
`.dockerignore` excludes `.env*`, secrets, generated Fabric parameters, tests and docs.

## 2. Field map (what goes where and where to get it)

| Field | Destination | Value / source |
| --- | --- | --- |
| `FABRIC_SQL_DATABASE` | Already literal in `render.yaml` | `lh_analytics` |
| `FABRIC_SQL_SCHEMA` | Already literal in `render.yaml` | `dbo` |
| `FABRIC_GOLD_SQL_DATABASE` | Already literal in `render.yaml` | `lh_gold` |
| `FABRIC_SQL_SERVER` | Render env secret (`sync: false`) | current `lh_analytics` SQL host below, or rediscover from Lakehouse `properties.sqlEndpointProperties.connectionString` |
| `FABRIC_GOLD_SQL_SERVER` | Render env secret (`sync: false`) | current `lh_gold` SQL host below |
| `AZURE_TENANT_ID` | Render env secret (`sync: false`) | `$sp.tenant` from the service principal or `az account show --query tenantId -o tsv` |
| `AZURE_CLIENT_ID` | Render env secret (`sync: false`) | `$sp.appId` of the Azure service principal |
| `AZURE_CLIENT_SECRET` | Render env secret (`sync: false`) | `$sp.password` — the client secret **Value**, never the Secret ID |
| `RENDER_API_KEY` | GitHub repository secret | Render Dashboard → Account Settings → API Keys, workspace = service workspace, permission **Deploys: Run** |
| `RENDER_SERVICE_ID` | GitHub repository secret | `srv-...` from `render services --output json` after Blueprint approval |
| `DASHBOARD_USERNAME` | Render env secret (`sync: false`, optional) | Login name for the optional dashboard access gate |
| `DASHBOARD_PASSWORD_HASH` | Render env secret (`sync: false`, optional) | `pbkdf2_sha256$...` hash generated with `uv run python app/access_control.py --hash` (never the plaintext password) |

### Optional dashboard access control

The dashboard is **public by default** when `DASHBOARD_USERNAME` and
`DASHBOARD_PASSWORD_HASH` are both unset: any visitor with the URL can trigger the app's read-only
SQL queries, consuming Fabric capacity and Render traffic. This is the accepted risk posture of the
PoC; the app logs a clear startup warning (`Dashboard access control disabled`) rather than
silently assuming private access. Render's free plan provides no in-app rate limiting or WAF, so
for a deliberately public deployment apply external rate limiting (for example a proxy or CDN in
front of Render), monitor Render and Fabric usage, and keep the trial expiry in mind.

To require sign-in, set both variables as Render environment secrets (`sync: false`; never commit
them). Generate only the hash locally; the plaintext password is prompted and not stored:

```powershell
uv run python app/access_control.py --hash
# paste the printed pbkdf2_sha256$... value into DASHBOARD_PASSWORD_HASH
```

When both are set, visitors must authenticate through the Streamlit sign-in gate before any SQL
loader or view renders; wrong credentials show `Invalid username or password.` and no query runs.
Setting only one variable or a malformed hash fails closed with a sanitized configuration error and
no SQL access. Sessions stay authenticated in Streamlit server state until the container restarts
or redeploys; rotate by updating both Render environment values and redeploying. The field table
above lists both variables; `render.yaml` declares them with `sync: false`.

### Current non-secret resource identifiers

Fabric workspaces:

| Workspace | ID | Lakehouse | Lakehouse ID | SQL host |
| --- | --- | --- | --- | --- |
| `ws_analytics_dev` | `f57e4a20-0d2b-4264-bf51-0b5a16f72a53` | `lh_analytics` | `d345819a-815a-48a8-a945-6087c17dcd7d` | `jasfyyk3tkze5er5hfv2p6pzgy-ebfh55jlbvsefp2rbnnbn5zkkm.datawarehouse.fabric.microsoft.com` |
| `ws_dataplatform_dev` | `a0d89c17-b828-455b-9ecc-efd5a056129a` | `lh_gold` | `8e1dd1c4-2414-40f0-861d-cdbda1aa399c` | `jasfyyk3tkze5er5hfv2p6pzgy-c6onribixbnulhwm57k2avqsti.datawarehouse.fabric.microsoft.com` |

The SQL host is **not** `<workspace-id>.datawarehouse.fabric.microsoft.com`. If a workspace or
lakehouse is recreated, get the current host from the REST API after `uv run fab auth login`:

```powershell
foreach ($pair in @(
  @("f57e4a20-0d2b-4264-bf51-0b5a16f72a53", "d345819a-815a-48a8-a945-6087c17dcd7d"),
  @("a0d89c17-b828-455b-9ecc-efd5a056129a", "8e1dd1c4-2414-40f0-861d-cdbda1aa399c")
)) {
  $r = uv run fab api "workspaces/$($pair[0])/lakehouses/$($pair[1])" --json | ConvertFrom-Json
  $r.result.data[0].text.properties.sqlEndpointProperties.connectionString
}
```

### Render subdomains, duplicates and the canonical URL

- Every `*.onrender.com` slug is globally unique and is **never released**: renaming a service
  does not change its slug, and deleting a service does not make its slug reusable. Once a
  service owns `fabric-forecast-dashboard.onrender.com`, a second service created for the same
  `render.yaml` gets a random suffix such as `fabric-forecast-dashboard-s4gd.onrender.com`.
- Do **not** try to rename the suffixed service to recover the canonical URL. If duplicates
  exist, keep and repair the original service that owns the canonical slug, then delete the
  duplicate service and disconnect its duplicate Blueprint:
  ```powershell
  # Preview/delete the duplicate service (use its srv-... id, never the canonical one)
  & $render services delete srv-<duplicate-id> --confirm
  # Disconnect the duplicate Blueprint (DELETE /v1/blueprints/<exs-id> returns 204;
  # it leaves the managed services intact, so delete the duplicate service as well)
  ```
  Copy valid environment values (especially `AZURE_CLIENT_SECRET`) to the canonical service
  through Render Dashboard → Environment or `PUT /v1/services/<srv>/env-vars/<KEY>`, trigger a
  deploy, verify `/_stcore/health` and SQL access, and update GitHub secret
  `RENDER_SERVICE_ID` to the canonical `srv-...`. Keep exactly one service and one Blueprint
  (`auto-sync=false`; GitHub Actions is the deploy trigger). Example recovered canonical service:
  `srv-dchv7lhksfps73ak05n0` at `https://fabric-forecast-dashboard.onrender.com`; duplicate
  `srv-dchvj140916s73en7kr0` and its Blueprint were removed.

## 3. Prerequisites

1. Repository is public and you have GitHub admin rights; `main` contains `render.yaml`,
   `Dockerfile`, `.dockerignore`, `.github/workflows/deploy-render.yml`, and this runbook.
   ```powershell
   git switch main
   git pull --ff-only
   Test-Path render.yaml, Dockerfile, .github\workflows\deploy-render.yml
   ```
2. Render account and workspace created; one Render free web service per workspace.
3. Azure CLI logged in (`az login --allow-no-subscriptions` if the tenant has no subscription).
4. `uv`, `fab` (Fabric CLI) and Render CLI available; `gh` authenticated for GitHub secrets.
5. Fabric admin has enabled **Tenant settings → Developer settings → Service principals can use
   Fabric APIs**. Without this, SPN authentication reaches the SQL endpoint but is refused.
6. Docker Desktop is optional for local image validation only.

## 4. Azure service principal and Fabric access

Create one dedicated service principal (skip if one already exists and you have its tenant,
app ID and secret):

```powershell
$sp = az ad sp create-for-rbac --name "fabric-forecast-dashboard-sp" --years 1 -o json | ConvertFrom-Json
$spObjId = az ad sp show --id $sp.appId --query id -o tsv
"tenant=$($sp.tenant) appId=$($sp.appId)"
# $sp.password is the client secret VALUE; keep it out of chat, logs and git.
```

If the password was lost, create another credential (it prints only the secret **Value**):

```powershell
az ad app credential reset --id $sp.appId --append --display-name "render" --years 1 `
  --query password -o tsv
```

The service principal needs read access to **both** Fabric workspaces. Viewer grants
CONNECT + ReadData on SQL analytics endpoints:

```powershell
$roleBody = @{
  principal = @{ id = $spObjId; type = "ServicePrincipal" }
  role      = "Viewer"
} | ConvertTo-Json -Compress
$tmp = Join-Path $env:TEMP "fabric-sp-role.json"
Set-Content $tmp $roleBody -Encoding utf8
foreach ($ws in @(
  "f57e4a20-0d2b-4264-bf51-0b5a16f72a53",  # ws_analytics_dev
  "a0d89c17-b828-455b-9ecc-efd5a056129a"   # ws_dataplatform_dev
)) {
  uv run fab api -X post "workspaces/$ws/roleAssignments" -i $tmp --json
}
Remove-Item $tmp
```

If a role assignment says it already exists, continue. If Viewer is insufficient because of
item-level or SQL access rules, grant item Read permission to the SPN or `SELECT` on the
required tables; do not grant write access.

## 5. Render CLI, login and workspace

Install the pinned CLI (v2.44.0) on Windows:

```powershell
$render = "$env:USERPROFILE\bin\render.exe"
if (-not (Test-Path $render)) {
  New-Item -ItemType Directory -Force (Split-Path $render) | Out-Null
  $zip = "$env:TEMP\render-cli.zip"
  Invoke-WebRequest -UseBasicParsing "https://github.com/render-oss/cli/releases/download/v2.44.0/cli_2.44.0_windows_amd64.zip" -OutFile $zip
  tar -xf $zip -C (Split-Path $render)
}
& $render --version
```

Linux release archives contain `cli_v2.44.0` (with `v`); Windows archives contain `render.exe`.
The GitHub Actions workflow extracts `/tmp/render-cli/cli_v2.44.0` via `find ... -name 'cli_*'`
(see #89/#90).

```powershell
& $render login
& $render workspaces
& $render workspace set <render-workspace-id> --confirm
& $render workspace current
```

Interactive `render login` opens the browser for the Render account; prefer it for local
Blueprint creation. `RENDER_API_KEY` (if set) overrides login tokens.

## 6. Render API key and service/Blueprint setup

The GitHub Actions workflow needs a Render API key scoped to the **same Render workspace as the
service** with **Deploys: Run** permission. A read-only key, a key from another workspace, or a
wrong service ID makes Render return HTTP 403, which the CLI reports as
`Error: you are not allowed to take this action`.

Create the key in Render Dashboard → **Account Settings → API Keys**:
- workspace: the Render workspace from step 5;
- permissions: Deploys → **Run** (read optional).

Create the Blueprint and service once (from `main` with `render.yaml`):

```powershell
& $render blueprints validate render.yaml
& $render blueprints create `
  --repo https://github.com/emiliodavola/end-to-end-fabric-ml `
  --branch main --path render.yaml --auto-sync=false --output json
$bp = "exs-..."   # copy the Blueprint ID from the output
& $render blueprints plan $bp --output json
```

`plan` writes `~/.render/state/manual-env-vars/<blueprint-id>.json` with the `sync: false`
keys. Fill all five values. With the SPN object still in the shell:

```powershell
$file = "$HOME\.render\state\manual-env-vars\$bp.json"
$rows = @(Get-Content $file -Raw | ConvertFrom-Json)
$values = @{
  AZURE_TENANT_ID        = $sp.tenant
  AZURE_CLIENT_ID        = $sp.appId
  AZURE_CLIENT_SECRET    = $sp.password
  FABRIC_SQL_SERVER      = "jasfyyk3tkze5er5hfv2p6pzgy-ebfh55jlbvsefp2rbnnbn5zkkm.datawarehouse.fabric.microsoft.com"
  FABRIC_GOLD_SQL_SERVER = "jasfyyk3tkze5er5hfv2p6pzgy-c6onribixbnulhwm57k2avqsti.datawarehouse.fabric.microsoft.com"
}
foreach ($row in $rows) {
  if ($values.ContainsKey($row.key)) { $row.value = [string]$values[$row.key] }
}
$rows | ConvertTo-Json -Depth 5 | Set-Content $file -Encoding utf8
& $render blueprints approve $bp --confirm --output json
& $render services --output json
```

The `approve` command reads and deletes the manual-env-vars file. `services --output json`
contains the service **`id` (`srv-...`)** for `fabric-forecast-dashboard` and its public URL.
Do not confuse `srv-...` (service ID), `exs-...` (Blueprint ID), Render workspace ID or Fabric
workspace IDs.

If Blueprint CLI creation (public alpha, CLI >= 2.35) is unavailable, create the service once
from `render.yaml` in the Render Dashboard and enter the same `sync: false` values there.
`sync: false` values are applied only when the Blueprint service is first created; later
Blueprint syncs ignore them.

## 7. GitHub repository secrets

```powershell
gh secret set RENDER_SERVICE_ID --repo emiliodavola/end-to-end-fabric-ml --body "srv-..."
gh secret set RENDER_API_KEY --repo emiliodavola/end-to-end-fabric-ml
gh secret list --repo emiliodavola/end-to-end-fabric-ml
```

`RENDER_API_KEY` is prompted without echo; use the key created in step 6 with **Deploys: Run**
in the service's Render workspace. `gh secret list` shows only names and timestamps.

## 8. Trigger and verify the deployment

Pushes to `main` touching `app/**`, `scripts/dashboard.py`, `src/fabric_forecast/**`, `Dockerfile`,
`.dockerignore`, `render.yaml`, `.streamlit/config.toml`, `pyproject.toml`, `uv.lock` or the workflow
trigger the deploy automatically. Manual dispatch deploys the current `main` commit; the gate skips a
run whose commit a newer `main` commit with deployable changes has superseded, so a queued dispatch
cannot roll the service back to an older image (#197). Manual trigger:

```powershell
gh workflow run deploy-render.yml --ref main
gh run watch
gh run list --repo emiliodavola/end-to-end-fabric-ml --workflow deploy-render.yml --limit 3
gh run view <run-id> --repo emiliodavola/end-to-end-fabric-ml --log-failed
```

The workflow installs Render CLI v2.44.0 with SHA-256 verification and runs:

```text
render deploys create "$RENDER_SERVICE_ID" --wait --confirm --commit "$GITHUB_SHA"
```

It exits non-zero on a failed deploy. Public failure steps never print raw Render logs: the
readiness and failure steps emit only a bounded excerpt (last 40 lines, cut to 400 characters)
after masking URLs, emails, GUIDs, known Fabric/Azure/Render hosts, service IDs, bearer/JWT tokens
and `key=value` secrets, hosts or databases; structured `dashboard readiness` fields (`category`,
`reference`, `commit`) are preserved and full logs remain in the Render dashboard. A malformed
deploy response prints only its JSON keys. Verify:

```powershell
Invoke-WebRequest -UseBasicParsing "https://<service>.onrender.com/_stcore/health"
```

Expected: HTTP `200 ok`. Open the service URL and check Forecast, Accuracy and Monitoring.

`/_stcore/health` is the process liveness check. SQL and authentication readiness is checked
separately: before Streamlit starts, the container runs `python app/readiness.py --timeout 10`,
which executes a bounded `SELECT 1` against the primary SQL endpoint and emits one structured log
line, for example:

```text
dashboard readiness status=ready category=ok timeout_seconds=10 reference=-
```

A failure reports `status=not_ready` with category `configuration` (missing `FABRIC_SQL_*`
variables), `authentication` (credentials or workspace permissions), `endpoint` (unreachable host
or timeout) or `unknown`, plus a correlation reference; secrets and raw exceptions are never
logged. On Render the line ends with `commit=<RENDER_GIT_COMMIT>` (for example
`dashboard readiness status=ready category=ok timeout_seconds=10 reference=- commit=<sha>`). The
workflow's `Verify dashboard SQL readiness` step first resolves the workspace ID from the Render API
(`RENDER_WORKSPACE`), then reads the Render logs from the deploy start timestamp
(`--start "$DEPLOY_STARTED_AT"`) and fails unless a `dashboard readiness` line for the target commit
reports `status=ready category=ok`, in addition to Render's liveness gate. The `Trigger Render
deploy` step also requires the Render deploy to finish `live` for the target commit (#197). The
probe timeout is bounded via pyodbc's connection/query timeout and can be tuned with `--timeout`; it
is not an HTTP endpoint and leaves `/_stcore/health` unchanged.

Production dashboard logs follow the same rule: failed SQL/serving requests record only a
sanitized category, operation context and correlation reference, never raw exception text or
tracebacks; the public reference in the UI matches the server log line.

## 9. Rotating or correcting service secrets after creation

`AZURE_CLIENT_SECRET` and other `sync: false` values live in the Render service environment.
Updating the Blueprint later does **not** update them. Use Render Dashboard → service →
**Environment** → edit `AZURE_CLIENT_SECRET` → save (redeploy if needed), or the Render API with
a key that has environment-variable write permission:

```powershell
$newSecret = Read-Host "New AZURE_CLIENT_SECRET value" -AsSecureString
$ptr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($newSecret)
$value = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)
[Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
$body = @{ value = $value } | ConvertTo-Json -Compress
Invoke-RestMethod -Method Put `
  -Uri "https://api.render.com/v1/services/<srv-id>/env-vars/AZURE_CLIENT_SECRET" `
  -Headers @{ Authorization = "Bearer $env:RENDER_API_KEY" } `
  -ContentType "application/json" -Body $body
Remove-Variable value, body
```

Then trigger/redeploy (`gh workflow run deploy-render.yml --ref main` or Render Manual Deploy).
After a new Azure client secret works, delete old/unused secrets in Entra ID.

## 10. Render plan, limits and lifecycle

- Rendering is a **free Docker web service**: 750 instance hours per workspace per month,
  512 MB RAM / 0.1 vCPU, 2 GB SSD; free service sleeps after 15 minutes without traffic and
  wakes in about a minute; ephemeral filesystem; no persistent disks or custom scaling. One
  free service per workspace.
- Outbound SMTP ports 25/465/587 are blocked by Render; TDS 1433 is allowed (confirm with
  `Test-NetConnection <host> -Port 1433` if connectivity fails). Render may suspend a free
  service with unusually high service-initiated external traffic (our cached SQL reads are
  low volume).
- The dashboard is read-only and public because the GitHub repository is public; Fabric data
  is aggregated NYC TLC counts, no PII. Use a dedicated least-privilege SPN and never share the
  Render API key.
- Live SQL stops when the Fabric trial freezes/expires (D26, 2027-01-20); this is a platform
  lifecycle limit, not a deployment error.

## 11. Render agents.md guidance (OpenCode)

Render recommends for OpenCode an optional plugin/MCP setup (`render.com/agents.md`,
`render.com/agents/opencode.md`). It edits `~/.config/opencode/opencode.json`, installs Render
skills/commands, needs `RENDER_API_KEY` in the environment the agent reads, and requires an
OpenCode restart:

```bash
curl -fsSL https://raw.githubusercontent.com/render-oss/render-opencode-plugin/main/install.sh | bash -s -- --enable-mcp
```

Verify with the Render MCP tool `list_workspaces`. Skills-only fallback:
`npx skills add render-oss/skills`. Local CLI validation before a Blueprint is
`render blueprints validate render.yaml` (requires an active Render workspace/login or
`RENDER_API_KEY`; it is not a network-free YAML check). This agent integration is optional for
deployment and was not committed to the repo.

## 12. Troubleshooting (observed errors and fixes)

| Symptom | Cause | Fix |
| --- | --- | --- |
| `AADSTS7000215: Invalid client secret provided. Ensure the secret ... is the client secret value, not the client secret ID` | Pasted the Entra **Secret ID** (GUID) instead of the secret **Value**, or an expired/wrong secret | Create/reset a client secret, copy the **Value**, update `AZURE_CLIENT_SECRET` in Render Environment (step 9), redeploy; remove old secrets |
| `DefaultAzureCredential failed to retrieve a token` / missing credential | One of `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET` missing or empty in Render; secret expired | Check all Render env vars; create a new secret if expired; save and redeploy |
| `Cannot read the SQL endpoint` / login failed / permission error | Tenant setting "Service principals can use Fabric APIs" disabled; SPN missing Viewer in one workspace; wrong SQL host; wrong database name | Enable tenant setting; assign Viewer in both workspaces; use current `connectionString` hosts from step 2; check Render logs |
| `Error: you are not allowed to take this action` in `Trigger Render deploy` | Render HTTP 403: API key read-only, key from a different workspace, or wrong `RENDER_SERVICE_ID` | Create a key in the service's workspace with Deploys: Run; verify `render services --output json` ID; update both GitHub secrets; rerun |
| `mv: cannot stat '/tmp/render-cli/cli_2.44.0'` | Linux CLI archive contains `cli_v2.44.0` (v prefix) | Workflow now locates `cli_*` and installs it (#89/#90); if bumping CLI version, verify archive contents |
| Workflow fails with empty `RENDER_API_KEY`/`RENDER_SERVICE_ID` | Secrets not set or set in another repo | `gh secret list`; set both secrets; rerun workflow |
| `render blueprints validate` says no workspace | CLI not logged in/no active workspace | `render login` or `$env:RENDER_API_KEY`; `render workspace set <id> --confirm` |
| Blueprint `manual-env-vars` values empty or ignored | File not filled before `approve`, or trying to update an existing service through a later Blueprint sync (`sync: false` ignored) | Fill the generated JSON before approve; update existing env via Render Environment/API (step 9) |
| Service builds but health check fails | Wrong port/address, missing ODBC driver, or Dockerfile build issue | Check Render build/deploy logs (`render logs -r <srv-id> --start 30m --limit 200`); confirm `0.0.0.0:${PORT:-8501}` and `/ _stcore/health` (`/_stcore/health` without space); local `docker build` smoke |
| `ModuleNotFoundError: No module named 'fabric_forecast'` during container startup | `scripts/dashboard.py` imports the shared package, but the image syncs only the app group with `--no-install-project` | Keep `COPY --chown=appuser:appuser src/fabric_forecast ./src/fabric_forecast` and `PYTHONPATH=/app/src` in `Dockerfile`; `tests/test_render_deploy.py` guards the contract |
| `ModuleNotFoundError: No module named 'fabric_forecast'` reappears after the image fix | A queued manual dispatch for an older commit ran after the fixed automatic deploy and redeployed the pre-fix image; the readiness step matched a stale log line from the earlier container | Fixed by the #197 gate (a commit superseded by newer deployable `main` changes is skipped) and deploy-scoped readiness checks (`--start` plus the `commit=` field); redeploy current `main` with `gh workflow run deploy-render.yml --ref main` |
| Freez/expired Fabric data or SQL stops responding after January 2027 | Trial capacity frozen/expired (D26) | Expected platform lifecycle; no snapshot fallback in this deployment |
| Two services exist, one at `...-<suffix>.onrender.com` | A second Blueprint/service was created while the original name was taken; Render slugs are global and never released | Repair the canonical owner service, delete the duplicate service + disconnect its Blueprint, update `RENDER_SERVICE_ID`; never rename the suffixed service (see section 2.1) |
| Service cold/slow after idle | Render free tier sleeps after 15 min | First request wakes in ~1 minute; upgrade plan for always-on if needed |
| Render 403 from API key even after setting secret | Key was rotated/regenerated; old value retained in GitHub secret | Regenerate key or create new scoped key and update `RENDER_API_KEY` via `gh secret set` |

## 13. Full teardown before the Fabric trial expiry (#93)

`scripts/destroy_all.py` tears down the Render dashboard and both Fabric workspaces together.
It is dry-run by default (prints the plan, exits `2`) and only `--yes` executes:

```powershell
$env:RENDER_API_KEY = "<Render API key with services/blueprints delete access>"
uv run python scripts/destroy_all.py                    # dry-run: Render + Fabric plan
uv run python scripts/destroy_all.py --yes              # execute (irreversible)
uv run python scripts/destroy_all.py --target fabric --yes   # Fabric only, no Render key
```

Execution order: disconnect the Render Blueprint (prevents recreation), delete the Render
service, destroy the Fabric `analytics` workspace, destroy the `dataplatform` workspace (or
reverse is unsafe because analytics reads `lh_gold`), and remove generated
`fabric/<profile>/parameter.yml` files. The Fabric capacity and the GitHub repository are never
touched, and a deleted `.onrender.com` slug is retired permanently. Run it before the trial
freeze on 2027-01-20 if you want a clean teardown; it is never scheduled automatically. The
Render API key needs service/Blueprint delete permissions, not just `Deploys: Run`.

## 14. Clean rebuild checklist (short form)

1. `git switch main && git pull --ff-only`.
2. Create/obtain SPN (step 4); assign Viewer to both Fabric workspaces; verify tenant SPN setting.
3. `render login`, choose workspace (step 5), create a scope-correct Render API key (step 6).
4. `render blueprints validate render.yaml`, `create`, `plan`, fill manual-env-vars JSON with
   all five values, `approve`; capture `srv-...` and URL.
5. Set GitHub secrets `RENDER_SERVICE_ID` and `RENDER_API_KEY` (step 7).
6. `gh workflow run deploy-render.yml --ref main` (step 8).
7. Verify `https://<service>.onrender.com/_stcore/health` and the three views.
