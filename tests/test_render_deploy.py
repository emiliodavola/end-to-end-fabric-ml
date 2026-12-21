"""Tests for the Render Blueprint, Docker image and GitHub Actions deploy workflow."""

from __future__ import annotations

import fnmatch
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


def _dockerignore_patterns() -> list[str]:
    """Return the active pattern lines from ``.dockerignore``.

    Returns:
        Stripped, non-empty, non-comment lines in file order.
    """
    return [
        line.strip()
        for line in DOCKERIGNORE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _component_matches(pattern_component: str, path_component: str) -> bool:
    """Match one path component against a single glob component.

    Args:
        pattern_component: One segment of a dockerignore pattern.
        path_component: One segment of the candidate relative path.

    Returns:
        ``True`` when the component glob matches the path segment.
    """
    return fnmatch.fnmatchcase(path_component, pattern_component)


def _glob_matches(pattern_parts: list[str], path_parts: list[str]) -> bool:
    """Match dockerignore component globs, including ``**``, against a path.

    Args:
        pattern_parts: Slash-separated pattern components.
        path_parts: Slash-separated candidate path components.

    Returns:
        ``True`` when the pattern covers the whole candidate path.
    """
    if not pattern_parts:
        return not path_parts
    head: str = pattern_parts[0]
    if head == "**":
        return _glob_matches(pattern_parts[1:], path_parts) or (
            bool(path_parts) and _glob_matches(pattern_parts, path_parts[1:])
        )
    if not path_parts:
        return False
    return _component_matches(head, path_parts[0]) and _glob_matches(
        pattern_parts[1:], path_parts[1:]
    )


def _dockerignore_excludes(patterns: list[str], relative_path: str) -> bool:
    """Return whether ``.dockerignore`` patterns exclude a build-context path.

    Args:
        patterns: Active pattern lines from ``.dockerignore``.
        relative_path: POSIX path relative to the build context root.

    Returns:
        ``True`` when an exclusion pattern matches the path or one of its parents.
    """
    path_parts: list[str] = [part for part in relative_path.split("/") if part]
    prefixes: list[list[str]] = [path_parts[:index] for index in range(1, len(path_parts) + 1)]
    excluded: bool = False
    for raw in patterns:
        negated: bool = raw.startswith("!")
        body: str = raw[1:].strip() if negated else raw
        cleaned: str = body.removeprefix("./").strip("/")
        if not cleaned:
            continue
        pattern_parts: list[str] = cleaned.split("/")
        if any(_glob_matches(pattern_parts, prefix) for prefix in prefixes):
            excluded = not negated
    return excluded


def _deployable_patterns() -> list[str]:
    """Return the path patterns from the workflow's ``is_deployable`` case branch.

    Returns:
        Component glob patterns in the order the workflow lists them.
    """
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = list(workflow["jobs"]["gate"]["steps"])
    decide: dict[str, Any] = next(
        step for step in steps if "Decide whether" in str(step.get("name", ""))
    )
    run: str = str(decide["run"])
    match: re.Match[str] | None = re.search(
        r'is_deployable\(\)\s*\{\s*case "\$1" in\s*\n\s*([^\n)]+)\)',
        run,
    )
    assert match is not None
    return [pattern.strip() for pattern in match.group(1).split("|")]


def _deployable_path(path: str, patterns: list[str]) -> bool:
    """Return whether a changed path matches one of the deployable patterns.

    Args:
        path: POSIX repository-relative path.
        patterns: Component glob patterns from the workflow's case branch.

    Returns:
        ``True`` when any pattern covers the whole path.
    """
    path_parts: list[str] = [part for part in path.split("/") if part]
    return any(
        _glob_matches([part for part in pattern.split("/") if part], path_parts)
        for pattern in patterns
    )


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
    assert "COPY --chown=appuser:appuser src/fabric_forecast ./src/fabric_forecast" in text
    assert "COPY --chown=appuser:appuser scripts/dashboard.py ./scripts/dashboard.py" in text
    assert "COPY --chown=appuser:appuser .streamlit/config.toml ./.streamlit/config.toml" in text
    assert 'PYTHONPATH="/app/src"' in text
    assert "useradd --create-home --uid 1000" in text
    assert "USER appuser" in text
    assert "EXPOSE 8501" in text
    assert "--server.port=${PORT:-8501}" in text
    assert "--server.address=0.0.0.0" in text
    assert "--server.headless=true" in text
    assert "USER root" not in text


def test_dockerfile_copies_shared_package_imported_by_dashboard() -> None:
    """The image includes the shared package required by ``scripts/dashboard.py``."""
    dashboard: str = (ROOT / "scripts" / "dashboard.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.intervals import interval_metrics" in dashboard
    text: str = DOCKERFILE.read_text(encoding="utf-8")
    assert "COPY --chown=appuser:appuser src/fabric_forecast ./src/fabric_forecast" in text
    assert 'PYTHONPATH="/app/src"' in text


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


def test_dockerignore_mirrors_gitignore_log_tmp_scratch_and_ide_patterns() -> None:
    """Local log, temp, scratch and IDE artifacts are excluded from the build context."""
    dockerignore: set[str] = set(_dockerignore_patterns())
    gitignore: set[str] = {
        line.strip()
        for line in (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    for pattern in (
        "*.log",
        "logs/",
        "tmp/",
        ".tmp/",
        "scratch/",
        "*.tmp",
        "*.bak",
        ".idea/",
        ".vscode/",
        "*.swp",
        "*.swo",
        ".DS_Store",
        "Thumbs.db",
        "desktop.ini",
    ):
        assert pattern in gitignore
        assert pattern in dockerignore
    patterns: list[str] = _dockerignore_patterns()
    for artifact in (
        "serve.log",
        "logs/serve.log",
        "tmp/upload.json",
        ".tmp/state.json",
        "scratch/probe.py",
        "run.tmp",
        "backup.bak",
        ".idea/workspace.xml",
        ".vscode/settings.json",
        "swap.swp",
        "swap.swo",
        ".DS_Store",
        "Thumbs.db",
        "desktop.ini",
    ):
        assert _dockerignore_excludes(patterns, artifact), artifact


def test_dockerignore_keeps_required_runtime_files_included() -> None:
    """Runtime files copied into the dashboard image remain in the build context."""
    patterns: list[str] = _dockerignore_patterns()
    for runtime_file in (
        "pyproject.toml",
        "uv.lock",
        "app/streamlit_app.py",
        "app/readiness.py",
        "scripts/dashboard.py",
        "src/fabric_forecast/__init__.py",
        ".streamlit/config.toml",
    ):
        assert not _dockerignore_excludes(patterns, runtime_file), runtime_file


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
    """The workflow runs after CI on main or manual dispatch with read-only permissions."""
    workflow: dict[str, Any] = _render_workflow()
    triggers: dict[str, Any] = workflow["on"]
    assert "pull_request" not in triggers
    assert "push" not in triggers
    assert triggers["workflow_dispatch"] is None or triggers["workflow_dispatch"] == {}
    workflow_run: dict[str, Any] = triggers["workflow_run"]
    assert workflow_run["workflows"] == ["CI"]
    assert workflow_run["types"] == ["completed"]
    assert workflow_run["branches"] == ["main"]
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["concurrency"]["cancel-in-progress"] is False
    gate: dict[str, Any] = workflow["jobs"]["gate"]
    assert gate["if"] == "github.ref == 'refs/heads/main'"
    assert gate["permissions"] == {"actions": "read", "contents": "read"}
    deploy: dict[str, Any] = workflow["jobs"]["deploy"]
    assert deploy["needs"] == "gate"
    assert "github.ref == 'refs/heads/main'" in str(deploy["if"])
    assert "needs.gate.outputs.allowed == 'true'" in str(deploy["if"])


def test_deploy_workflow_gate_requires_successful_ci_for_main_push() -> None:
    """The gate requires a successful CI push run on main and the deployable paths."""
    workflow: dict[str, Any] = _render_workflow()
    gate: dict[str, Any] = workflow["jobs"]["gate"]
    steps: list[dict[str, Any]] = list(gate["steps"])
    checkout: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["with"]["ref"] == "${{ github.event.workflow_run.head_sha || github.sha }}"
    assert checkout["with"]["fetch-depth"] == 2
    assert checkout["with"]["persist-credentials"] is False
    target: dict[str, Any] = next(
        step for step in steps if "Resolve target commit" in str(step.get("name", ""))
    )
    assert target["env"]["WORKFLOW_RUN_SHA"] == "${{ github.event.workflow_run.head_sha }}"
    assert target["env"]["DISPATCH_SHA"] == "${{ github.sha }}"
    decide: dict[str, Any] = next(
        step for step in steps if "Decide whether" in str(step.get("name", ""))
    )
    env: dict[str, Any] = decide["env"]
    assert env["GH_TOKEN"] == "${{ secrets.GITHUB_TOKEN }}"
    assert env["RUN_CONCLUSION"] == "${{ github.event.workflow_run.conclusion }}"
    assert env["RUN_EVENT"] == "${{ github.event.workflow_run.event }}"
    assert env["RUN_BRANCH"] == "${{ github.event.workflow_run.head_branch }}"
    assert (
        env["RUN_HEAD_REPOSITORY"] == "${{ github.event.workflow_run.head_repository.full_name }}"
    )
    run: str = str(decide["run"])
    assert 'if [ "$RUN_CONCLUSION" != "success" ]' in run
    assert '[ "$RUN_EVENT" != "push" ]' in run
    assert '[ "$RUN_BRANCH" != "main" ]' in run
    assert '[ "$RUN_HEAD_REPOSITORY" != "$REPOSITORY" ]' in run
    assert "allowed=false" in run
    assert 'echo "allowed=$allowed" >> "$GITHUB_OUTPUT"' in run
    assert "actions/workflows/ci.yml/runs" in run
    assert "head_sha=${SHA}" in run
    assert "event=push" in run
    assert "branch=main" in run
    assert 'if [ "$status" != "completed" ] || [ "$conclusion" != "success" ]' in run
    assert "git diff --name-only" in run
    for pattern in (
        "app/**",
        "scripts/dashboard.py",
        "src/fabric_forecast/**",
        "Dockerfile",
        ".dockerignore",
        "render.yaml",
        ".streamlit/config.toml",
        "pyproject.toml",
        "uv.lock",
        ".github/workflows/deploy-render.yml",
    ):
        assert pattern in run


def test_deployable_paths_include_shared_package_and_image_runtime() -> None:
    """Shared-library and every other image runtime path trigger the Render deploy."""
    patterns: list[str] = _deployable_patterns()
    assert "src/fabric_forecast/**" in patterns
    assert "app/**" in patterns
    for path in (
        "app/streamlit_app.py",
        "app/readiness.py",
        "app/nested/helper.py",
        "scripts/dashboard.py",
        "src/fabric_forecast/intervals.py",
        "src/fabric_forecast/atomic_io.py",
        "src/fabric_forecast/nested/module.py",
        ".streamlit/config.toml",
        "pyproject.toml",
        "uv.lock",
        "Dockerfile",
        ".dockerignore",
        "render.yaml",
        ".github/workflows/deploy-render.yml",
    ):
        assert _deployable_path(path, patterns), path


def test_deployable_paths_exclude_non_runtime_files() -> None:
    """Documentation, tests, Fabric definitions and unrelated scripts stay excluded."""
    patterns: list[str] = _deployable_patterns()
    for path in (
        "docs/runbook.md",
        "docs/render-deployment.md",
        "tests/test_render_deploy.py",
        "odd/tasks/bug-sweep-2026-12.md",
        "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py",
        "conf/ingest.json",
        "scripts/status.py",
        ".github/workflows/ci.yml",
        "README.md",
        "AGENTS.md",
    ):
        assert not _deployable_path(path, patterns), path


def test_deploy_workflow_skips_a_commit_superseded_on_main() -> None:
    """A queued run for an older commit cannot roll back a newer deploy."""
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = list(workflow["jobs"]["gate"]["steps"])
    decide: dict[str, Any] = next(
        step for step in steps if "Decide whether" in str(step.get("name", ""))
    )
    run: str = str(decide["run"])
    assert 'gh api "repos/${REPOSITORY}/commits/main"' in run
    assert "compare/${SHA}...${tip}" in run
    assert "skipping stale deploy" in run
    assert "is_deployable" in run
    assert "allowed=false" in run


def test_deploy_job_requires_a_live_render_deploy_of_the_target_commit() -> None:
    """The deploy response is parsed and must be ``live`` for the target commit."""
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = list(workflow["jobs"]["deploy"]["steps"])
    deploy: dict[str, Any] = next(
        step for step in steps if "Trigger Render deploy" in str(step.get("name", ""))
    )
    run: str = str(deploy["run"])
    assert "started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)" in run
    assert ".deploy.status // .status" in run
    assert ".deploy.id // .id" in run
    assert ".deploy.commit.id // .commit.id" in run
    assert '[ "$status" != "live" ]' in run
    assert '[ "$deployed_commit" != "$COMMIT" ]' in run


def test_deploy_job_checks_out_the_gated_commit() -> None:
    """The deploy job deploys exactly the commit approved by the gate."""
    workflow: dict[str, Any] = _render_workflow()
    steps: list[dict[str, Any]] = list(workflow["jobs"]["deploy"]["steps"])
    checkout: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["with"]["ref"] == "${{ needs.gate.outputs.commit }}"
    assert checkout["with"]["persist-credentials"] is False
    deploy: dict[str, Any] = next(
        step for step in steps if "Trigger Render deploy" in str(step.get("name", ""))
    )
    assert deploy["env"]["COMMIT"] == "${{ needs.gate.outputs.commit }}"


def test_ci_runs_tests_on_python_312_and_313_matrix() -> None:
    """CI keeps the required check name and tests Python 3.12 and 3.13."""
    ci: Any = yaml.safe_load(
        (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    )
    checks: dict[str, Any] = ci["jobs"]["checks"]
    assert checks["name"] == "Lint, type-check and test"
    assert "strategy" not in checks
    tests: dict[str, Any] = ci["jobs"]["tests"]
    assert tests["name"] == "Test (Python ${{ matrix.python-version }})"
    assert tests["strategy"]["fail-fast"] is False
    assert tests["strategy"]["matrix"]["python-version"] == ["3.12", "3.13"]
    assert tests["env"]["UV_PYTHON"] == "${{ matrix.python-version }}"
    steps: list[dict[str, Any]] = list(tests["steps"])
    checkout: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["uses"].startswith("actions/checkout@")
    assert SHA_PATTERN.match(checkout["uses"].split("@", 1)[1])
    assert checkout["with"]["persist-credentials"] is False
    setup: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")) == "Install uv"
    )
    assert setup["uses"].startswith("astral-sh/setup-uv@")
    assert SHA_PATTERN.match(setup["uses"].split("@", 1)[1])
    run: str = "\n".join(str(step.get("run", "")) for step in steps)
    assert "uv sync --frozen --group forecast --group app" in run
    assert "uv run pytest" in run


def test_deploy_workflow_uses_pinned_render_cli_and_secrets() -> None:
    """The workflow installs a verified Render CLI and deploys the exact commit."""
    workflow: dict[str, Any] = _render_workflow()
    assert workflow["env"]["RENDER_CLI_VERSION"] == "v2.44.0"
    job: dict[str, Any] = workflow["jobs"]["deploy"]
    assert job["needs"] == "gate"
    assert "needs.gate.outputs.allowed == 'true'" in str(job["if"])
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
    assert deploy["env"]["COMMIT"] == "${{ needs.gate.outputs.commit }}"
    failure_logs: dict[str, Any] = next(
        step for step in steps if "recent logs" in str(step.get("name", "")).lower()
    )
    assert failure_logs["if"] == "failure()"
    assert 'render logs -r "$SRV"' in str(failure_logs["run"])
    workflow_text: str = WORKFLOW.read_text(encoding="utf-8")
    assert "KOYEB" not in workflow_text
    assert "service-instance-type" not in workflow_text


def test_render_docs_record_ci_gate_and_active_workflow() -> None:
    """The runbook records the CI gate and the workflow's active state."""
    runbook: str = (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8")
    assert "workflow_run" in runbook
    assert "disabled_manually" not in runbook
    assert "successful `CI` push run" in runbook or "successful CI push run" in runbook
    assert "re-enabled" in runbook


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
    readiness_step: dict[str, Any] = steps[readiness_index]
    readiness_run: str = str(readiness_step["run"])
    assert 'render logs -r "$SRV"' in readiness_run
    assert '--start "$DEPLOY_STARTED_AT"' in readiness_run
    assert 'grep "commit=${COMMIT}"' in readiness_run
    assert "dashboard readiness" in readiness_run
    assert "status=ready category=ok" in readiness_run
    assert "redact_render_logs" in readiness_run
    assert "tail -n 40" in readiness_run
    assert "cut -c1-400" in readiness_run
    assert "printf '%s\\n' \"$logs\"\n" not in readiness_run
    assert readiness_step["env"]["DEPLOY_STARTED_AT"] == "${{ steps.deploy.outputs.started_at }}"
    assert readiness_step["env"]["COMMIT"] == "${{ needs.gate.outputs.commit }}"
    assert "healthCheckPath" in (ROOT / "render.yaml").read_text(encoding="utf-8")
    assert "/_stcore/health" in (ROOT / "render.yaml").read_text(encoding="utf-8")


def test_deploy_workflow_redacts_failure_logs_and_never_dumps_raw_output() -> None:
    """Public failure steps print bounded redacted excerpts, never raw Render logs."""
    workflow: dict[str, Any] = _render_workflow()
    deploy_steps: list[dict[str, Any]] = list(workflow["jobs"]["deploy"]["steps"])
    readiness_step: dict[str, Any] = next(
        step for step in deploy_steps if "readiness" in str(step.get("name", "")).lower()
    )
    failure_step: dict[str, Any] = next(
        step for step in deploy_steps if "recent logs" in str(step.get("name", "")).lower()
    )
    deploy_step: dict[str, Any] = next(
        step for step in deploy_steps if str(step.get("name", "")) == "Trigger Render deploy"
    )
    deploy_run: str = str(deploy_step["run"])
    assert "cat /tmp/render-deploy.json" not in deploy_run
    assert "raw body not printed" in deploy_run
    for step in (readiness_step, failure_step):
        run: str = str(step["run"])
        assert "redact_render_logs()" in run
        assert "sed -E" in run
        assert "tail -n 40" in run
        assert "cut -c1-400" in run
        assert "[redacted-url]" in run
        assert "[redacted-email]" in run
        assert "[redacted-id]" in run
        assert "[redacted-host]" in run
        assert "[redacted-service]" in run
        assert "[redacted-token]" in run
        assert "[redacted-jwt]" in run
        assert "render logs" in run
    readiness_run: str = str(readiness_step["run"])
    assert "| tail -n 40 | redact_render_logs | cut -c1-400" in readiness_run
    assert "grep 'dashboard readiness ' | grep \"commit=${COMMIT}\"" in readiness_run
    failure_step_run: str = str(failure_step["run"])
    assert 'render logs -r "$SRV" --start 30m --limit 200 > "$raw" 2>&1 || true' in failure_step_run
    assert 'tail -n 40 "$raw" | redact_render_logs | cut -c1-400' in failure_step_run
    assert "cat " not in failure_step_run
    assert "Render dashboard" in failure_step_run


def test_render_docs_describe_the_readiness_probe() -> None:
    """The Render guide documents liveness vs readiness and the workflow check."""
    guide: str = (ROOT / "docs" / "render-deployment.md").read_text(encoding="utf-8")
    assert "readiness" in guide.lower()
    assert "app/readiness.py" in guide
    assert "/_stcore/health" in guide
    assert "status=ready category=ok" in guide
    assert "SELECT 1" in guide
    assert "src/fabric_forecast" in guide
    assert "PYTHONPATH" in guide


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
        index for index, name in enumerate(names) if "recent logs" in name.lower()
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
