"""Tests for the Render Blueprint, Docker image and GitHub Actions deploy workflow."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import yaml

ROOT: Path = Path(__file__).resolve().parents[1]
RENDER_YAML: Path = ROOT / "render.yaml"
DOCKERFILE: Path = ROOT / "Dockerfile"
DOCKERIGNORE: Path = ROOT / ".dockerignore"
WORKFLOW: Path = ROOT / ".github" / "workflows" / "deploy-render.yml"
SHA_PATTERN: re.Pattern[str] = re.compile(r"^[0-9a-f]{40}$")


def _render_service() -> dict[str, Any]:
    """Return the single Render web service declared by ``render.yaml``.

    Returns:
        Result of ``_render_service``.
    """
    document: dict[str, Any] = yaml.safe_load(RENDER_YAML.read_text(encoding="utf-8"))
    services: list[dict[str, Any]] = document["services"]
    assert len(services) == 1
    return services[0]


def _render_workflow() -> dict[str, Any]:
    """Return the parsed Render deployment workflow with ``on`` normalized.

    Returns:
        Result of ``_render_workflow``.
    """
    loaded: Any = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    workflow: dict[str, Any] = {str(key): value for key, value in loaded.items()}
    if "on" not in workflow and "True" in workflow:
        workflow["on"] = workflow.pop("True")
    return workflow


def test_render_blueprint_declares_free_docker_service() -> None:
    """The Blueprint declares a free Docker web service with a Streamlit health check."""
    service: dict[str, Any] = _render_service()
    assert service["type"] == "web"
    assert service["runtime"] == "docker"
    assert service["plan"] == "free"
    assert service["region"] == "virginia"
    assert service["branch"] == "main"
    assert service["dockerfilePath"] == "./Dockerfile"
    assert service["dockerContext"] == "."
    assert service["healthCheckPath"] == "/_stcore/health"
    assert service["autoDeployTrigger"] == "off"


def test_render_blueprint_env_vars_and_secret_placeholders() -> None:
    """Non-secret config is literal; credentials and hosts use sync: false."""
    service: dict[str, Any] = _render_service()
    env_vars: dict[str, dict[str, Any]] = {str(item["key"]): item for item in service["envVars"]}
    assert env_vars["FABRIC_SQL_DATABASE"]["value"] == "lh_analytics"
    assert env_vars["FABRIC_SQL_SCHEMA"]["value"] == "dbo"
    assert env_vars["FABRIC_GOLD_SQL_DATABASE"]["value"] == "lh_gold"
    for key in (
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
        "FABRIC_SQL_SERVER",
        "FABRIC_GOLD_SQL_SERVER",
    ):
        assert env_vars[key]["sync"] is False
        assert "value" not in env_vars[key]


def test_dockerfile_contract() -> None:
    """The image installs ODBC 18, syncs the app group and listens on Render's PORT."""
    text: str = DOCKERFILE.read_text(encoding="utf-8")
    assert "FROM python:3.12-slim-bookworm" in text
    assert "msodbcsql18" in text
    assert "unixodbc" in text
    assert (
        "uv sync --frozen --no-dev --no-default-groups --only-group app --no-install-project"
        in text
    )
    assert "COPY --chown=appuser:appuser app ./app" in text
    assert "COPY --chown=appuser:appuser scripts/dashboard.py ./scripts/dashboard.py" in text
    assert "COPY --chown=appuser:appuser .streamlit/config.toml ./.streamlit/config.toml" in text
    assert "useradd --create-home --uid 1000" in text
    assert "USER appuser" in text
    assert "EXPOSE 8501" in text
    assert "--server.port=${PORT:-8501}" in text
    assert "--server.address=0.0.0.0" in text
    assert "--server.headless=true" in text
    assert "USER root" not in text


def test_dockerfile_pins_base_image_odbc_and_verified_uv() -> None:
    """The build inputs are pinned: base digest, ODBC version, uv checksum."""
    text: str = DOCKERFILE.read_text(encoding="utf-8")
    assert re.search(r"^FROM python:3\.12-slim-bookworm@sha256:[0-9a-f]{64}$", text, re.MULTILINE)
    assert "ARG UV_VERSION=0.13.14" in text
    assert "ARG UV_SHA256=7102a7a85acbd33cd847451ead0b1e955ce28029e17ddb6bcc2bbc35f8fa2595" in text
    assert "uv-x86_64-unknown-linux-gnu.tar.gz" in text
    assert "sha256sum -c -" in text
    assert "ARG MSODBCSQL18_VERSION=18.7.2.1-1" in text
    assert "msodbcsql18=${MSODBCSQL18_VERSION}" in text
    assert "pip install" not in text


def test_pyproject_pins_build_backend_and_app_bounds_match_lock() -> None:
    """Hatchling is pinned and app lower bounds equal the locked versions."""
    project: dict[str, Any] = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert project["build-system"]["requires"] == ["hatchling==1.33.0"]
    app_dependencies: list[str] = list(project["dependency-groups"]["app"])
    lock: dict[str, Any] = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked_versions: dict[str, str] = {
        str(package["name"]): str(package["version"]) for package in lock["package"]
    }
    declared: dict[str, str] = {}
    for requirement in app_dependencies:
        match: re.Match[str] | None = re.fullmatch(
            r"([A-Za-z0-9_.-]+)>=([0-9][A-Za-z0-9_.-]*)", requirement
        )
        assert match is not None, requirement
        declared[match.group(1)] = match.group(2)
    assert declared == {
        "altair": locked_versions["altair"],
        "azure-identity": locked_versions["azure-identity"],
        "pandas": locked_versions["pandas"],
        "pyodbc": locked_versions["pyodbc"],
        "sqlalchemy": locked_versions["sqlalchemy"],
        "streamlit": locked_versions["streamlit"],
    }


def test_dependabot_tracks_the_docker_ecosystem() -> None:
    """Dependabot monitors the Dockerfile alongside uv and GitHub Actions."""
    config: dict[str, Any] = yaml.safe_load(
        (ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8")
    )
    updates: dict[str, dict[str, Any]] = {
        str(update["package-ecosystem"]): update for update in config["updates"]
    }
    assert {"uv", "github-actions", "docker"} <= set(updates)
    docker: dict[str, Any] = updates["docker"]
    assert docker["directory"] == "/"
    assert docker["schedule"]["interval"] == "monthly"


def test_dependabot_ignores_pinned_python_and_forecast_mirror() -> None:
    """Dependabot keeps Python on 3.12 and leaves the forecast mirror to Fabric."""
    config: dict[str, Any] = yaml.safe_load(
        (ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8")
    )
    updates: dict[str, dict[str, Any]] = {
        str(update["package-ecosystem"]): update for update in config["updates"]
    }
    docker_ignores: list[dict[str, Any]] = updates["docker"]["ignore"]
    assert {
        "dependency-name": "python",
        "update-types": [
            "version-update:semver-major",
            "version-update:semver-minor",
        ],
    } in docker_ignores
    uv_ignored: set[str] = {str(entry["dependency-name"]) for entry in updates["uv"]["ignore"]}
    assert {
        "hierarchicalforecast",
        "mlforecast",
        "numpy",
        "pandas",
        "scikit-learn",
        "scipy",
    } <= uv_ignored


def test_docs_use_frozen_app_sync() -> None:
    """Dashboard docs sync the locked app dependency group."""
    for relative in ("README.md", "AGENTS.md", "docs/runbook.md"):
        text: str = (ROOT / relative).read_text(encoding="utf-8")
        assert "uv sync --frozen --group app" in text
        assert "uv sync --group app" not in text


def test_dockerignore_excludes_secrets_and_non_runtime_files() -> None:
    """Build context excludes credentials, generated configs and test/doc artifacts."""
    entries: set[str] = {
        line.strip()
        for line in DOCKERIGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    for required in (
        ".git",
        ".github",
        ".venv",
        ".env",
        ".env.*",
        ".streamlit/secrets.toml",
        ".streamlit/secrets.*",
        "*.pem",
        "*.key",
        "*.pfx",
        "*.p12",
        ".azure",
        ".aws",
        ".git-credentials",
        "fabric",
        "conf",
        "docs",
        "odd",
        "tests",
        "data",
    ):
        assert required in entries


def test_ignore_files_cover_secret_patterns() -> None:
    """Both ignore files exclude secret patterns; gitignore covers nested parameter files."""
    gitignore: str = (ROOT / ".gitignore").read_text(encoding="utf-8")
    for pattern in (
        ".streamlit/secrets.*",
        "*.pem",
        "*.key",
        "*.pfx",
        "*.p12",
        ".aws/",
        ".git-credentials",
        "fabric/**/parameter.yml",
    ):
        assert pattern in gitignore


def test_deploy_workflow_checkout_does_not_persist_credentials() -> None:
    """The Render deploy checkout drops persisted credentials."""
    job: dict[str, Any] = _render_workflow()["jobs"]["deploy"]
    checkout: dict[str, Any] = next(
        step for step in job["steps"] if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["with"]["persist-credentials"] is False


def test_ci_audits_app_group_and_limits_secret_scan_permissions() -> None:
    """CI syncs/audits app dependencies and the secret scan keeps read-only permissions."""
    ci: Any = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    )
    checks: dict[str, Any] = ci["jobs"]["checks"]
    sync_steps: list[dict[str, Any]] = [
        step for step in checks["steps"] if "--group forecast" in str(step.get("run", ""))
    ]
    assert any("--group app" in str(step["run"]) for step in sync_steps)
    audit: str = "\n".join(str(step.get("run", "")) for step in checks["steps"])
    assert "pip-audit" in audit
    secret_scan: dict[str, Any] = ci["jobs"]["secret-scan"]
    assert secret_scan["permissions"] == {"contents": "read"}
    template: str = (ROOT / ".github" / "pull_request_template.md").read_text(encoding="utf-8")
    assert "forecast and app dependency groups" in template


def test_deploy_workflow_triggers_and_permissions() -> None:
    """The workflow deploys only main pushes/manual runs with read-only permissions."""
    workflow: dict[str, Any] = _render_workflow()
    triggers: dict[str, Any] = workflow["on"]
    assert "pull_request" not in triggers
    assert triggers["workflow_dispatch"] is None or triggers["workflow_dispatch"] == {}
    push: dict[str, Any] = triggers["push"]
    assert push["branches"] == ["main"]
    paths: set[str] = set(push["paths"])
    assert {
        "app/**",
        "scripts/dashboard.py",
        "Dockerfile",
        ".dockerignore",
        "render.yaml",
        ".streamlit/config.toml",
        "pyproject.toml",
        "uv.lock",
        ".github/workflows/deploy-render.yml",
    } <= paths
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["concurrency"]["cancel-in-progress"] is False


def test_deploy_workflow_uses_pinned_render_cli_and_secrets() -> None:
    """The workflow installs a verified Render CLI and deploys the exact commit."""
    workflow: dict[str, Any] = _render_workflow()
    assert workflow["env"]["RENDER_CLI_VERSION"] == "v2.44.0"
    job: dict[str, Any] = workflow["jobs"]["deploy"]
    assert job["if"] == "github.ref == 'refs/heads/main'"
    steps: list[dict[str, Any]] = job["steps"]
    checkout: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["uses"].startswith("actions/checkout@")
    checkout_ref: str = checkout["uses"].split("@", 1)[1]
    assert SHA_PATTERN.match(checkout_ref)
    install: dict[str, Any] = next(
        step for step in steps if "Install the Render CLI" in str(step.get("name", ""))
    )
    install_run: str = str(install["run"])
    assert "RENDER_CLI_VERSION" in install_run
    assert "SHA256SUMS" in install_run
    assert "sha256sum -c -" in install_run
    assert "find /tmp/render-cli -maxdepth 1 -type f -name 'cli_*'" in install_run
    assert "install -m 0755" in install_run
    assert "render --version" in install_run
    deploy: dict[str, Any] = next(
        step for step in steps if "Trigger Render deploy" in str(step.get("name", ""))
    )
    deploy_run: str = str(deploy["run"])
    assert 'render deploys create "$SRV"' in deploy_run
    assert "--wait" in deploy_run
    assert "--confirm" in deploy_run
    assert '--commit "$COMMIT"' in deploy_run
    assert deploy["env"]["RENDER_API_KEY"] == "${{ secrets.RENDER_API_KEY }}"
    assert deploy["env"]["SRV"] == "${{ secrets.RENDER_SERVICE_ID }}"
    failure_logs: dict[str, Any] = next(
        step for step in steps if "Dump recent logs" in str(step.get("name", ""))
    )
    assert failure_logs["if"] == "failure()"
    assert 'render logs -r "$SRV"' in str(failure_logs["run"])
    workflow_text: str = WORKFLOW.read_text(encoding="utf-8")
    assert "KOYEB" not in workflow_text
    assert "service-instance-type" not in workflow_text


def test_render_docs_are_present() -> None:
    """Docs point to the full Render runbook and cover the known failure modes."""
    runbook: str = (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8")
    readme: str = (ROOT / "README.md").read_text(encoding="utf-8")
    agents: str = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    decisions: str = (ROOT / "docs" / "architecture-decisions.md").read_text(encoding="utf-8")
    guide: str = (ROOT / "docs" / "render-deployment.md").read_text(encoding="utf-8")
    for content in (runbook, readme, agents, decisions):
        assert "Render" in content or "render.yaml" in content
    assert "render-deployment.md" in runbook
    assert "render-deployment.md" in readme
    assert "render-deployment.md" in decisions
    assert "deploy-render.yml" in runbook
    assert "RENDER_SERVICE_ID" in guide
    assert "AADSTS7000215" in guide
    assert "client secret ID" in guide
    assert "Deploys: Run" in guide
    assert "canonical" in guide
    assert "fabric-forecast-dashboard.onrender.com" in guide
    assert "render.yaml" in agents
    assert "Dockerfile" in agents


def test_dockerfile_runs_readiness_probe_before_streamlit() -> None:
    """The container emits a structured SQL readiness line before Streamlit starts."""
    text: str = DOCKERFILE.read_text(encoding="utf-8")
    assert "python app/readiness.py" in text
    assert "exec streamlit run app/streamlit_app.py" in text
    assert "|| true" in text


def test_deploy_workflow_verifies_dashboard_readiness() -> None:
    """The Render deploy workflow checks the SQL readiness result after deploy."""
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = workflow["jobs"]["deploy"]["steps"]
    names: list[str] = [str(step.get("name", "")) for step in steps]
    deploy_index: int = next(
        index for index, name in enumerate(names) if name == "Trigger Render deploy"
    )
    readiness_index: int = next(
        index for index, name in enumerate(names) if "readiness" in name.lower()
    )
    assert readiness_index > deploy_index
    readiness_run: str = str(steps[readiness_index]["run"])
    assert 'render logs -r "$SRV"' in readiness_run
    assert "dashboard readiness" in readiness_run
    assert "status=ready category=ok" in readiness_run
    assert "healthCheckPath" in (ROOT / "render.yaml").read_text(encoding="utf-8")
    assert "/_stcore/health" in (ROOT / "render.yaml").read_text(encoding="utf-8")


def test_render_docs_describe_the_readiness_probe() -> None:
    """The Render guide documents liveness vs readiness and the workflow check."""
    guide: str = (ROOT / "docs" / "render-deployment.md").read_text(encoding="utf-8")
    assert "readiness" in guide.lower()
    assert "app/readiness.py" in guide
    assert "/_stcore/health" in guide
    assert "status=ready category=ok" in guide
    assert "SELECT 1" in guide


def test_deploy_workflow_resolves_render_workspace_before_reading_logs() -> None:
    """The workflow resolves the workspace ID so non-interactive log calls work."""
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = workflow["jobs"]["deploy"]["steps"]
    names: list[str] = [str(step.get("name", "")) for step in steps]
    resolve_index: int = names.index("Resolve Render workspace")
    readiness_index: int = next(
        index for index, name in enumerate(names) if "readiness" in name.lower()
    )
    failure_logs_index: int = next(
        index for index, name in enumerate(names) if "Dump recent logs" in name
    )
    assert resolve_index < readiness_index < failure_logs_index
    resolve: dict[str, Any] = steps[resolve_index]
    run: str = str(resolve["run"])
    assert "https://api.render.com/v1/services/$SRV" in run
    assert "ownerId" in run
    assert "RENDER_WORKSPACE" in run
    assert "GITHUB_ENV" in run
    assert resolve["env"]["RENDER_API_KEY"] == "${{ secrets.RENDER_API_KEY }}"
    assert resolve["env"]["SRV"] == "${{ secrets.RENDER_SERVICE_ID }}"
