"""Tests that docs, commands and critical constants stay aligned with the repo."""

from __future__ import annotations

import re
from pathlib import Path

import replay
import schedule_forecast

from fabric_forecast import watermark

ROOT: Path = Path(__file__).resolve().parents[1]


def _read(relative: str) -> str:
    """Read a repository-relative UTF-8 text file.

    Args:
        relative: Repository-relative path.

    Returns:
        The file content.
    """
    return (ROOT / relative).read_text(encoding="utf-8")


def _normalized(text: str) -> str:
    """Collapse whitespace for prose assertions.

    Args:
        text: Input text.

    Returns:
        Text with runs of whitespace collapsed to single spaces.
    """
    return re.sub(r"\s+", " ", text)


def test_justfile_recipes_are_documented_and_scripts_exist() -> None:
    """Every just recipe is listed in the docs and every wrapped script exists."""
    justfile: str = _read("justfile")
    recipes: list[str] = []
    for line in justfile.splitlines():
        match: re.Match[str] | None = re.match(r"^([a-z][a-z0-9-]*)(?: [^:]*)?:$", line)
        if match is not None:
            recipes.append(match.group(1))
    documented_recipes: list[str] = [name for name in recipes if name != "default"]
    assert documented_recipes
    for relative in ("README.md", "AGENTS.md", "docs/runbook.md"):
        text: str = _read(relative)
        for name in documented_recipes:
            pattern: re.Pattern[str] = re.compile(
                rf"(?<![A-Za-z0-9-]){re.escape(name)}(?![A-Za-z0-9-])"
            )
            assert pattern.search(text), f"{relative} does not mention just recipe {name}"
    readme: str = _read("README.md")
    invoked_recipes: set[str] = set(re.findall(r"(?m)^just ([a-z][a-z0-9-]*)", readme))
    assert invoked_recipes
    assert invoked_recipes <= set(recipes), sorted(invoked_recipes - set(recipes))
    scripts: set[str] = set(re.findall(r"scripts/[A-Za-z0-9_]+\.py", justfile))
    assert scripts
    for script in sorted(scripts):
        assert (ROOT / script).is_file(), script


def test_odd_task_documents_are_listed_in_current_state_docs() -> None:
    """Every odd/tasks document is listed in AGENTS, runbook and ADR layout."""
    names: list[str] = sorted(path.stem for path in (ROOT / "odd" / "tasks").glob("*.md"))
    assert names
    for relative in ("AGENTS.md", "docs/runbook.md", "docs/architecture-decisions.md"):
        text: str = _read(relative)
        for name in names:
            assert name in text, f"{relative} omits odd/tasks/{name}.md"


def test_markdown_local_links_resolve() -> None:
    """Local Markdown links and image targets resolve to existing files."""
    files: list[Path] = [
        ROOT / "README.md",
        ROOT / "AGENTS.md",
        *sorted((ROOT / "docs").glob("*.md")),
        *sorted((ROOT / "odd" / "tasks").glob("*.md")),
    ]
    missing: list[str] = []
    for path in files:
        text: str = path.read_text(encoding="utf-8")
        for target in re.findall(r"\[[^\]]*\]\(([^)\s]+)\)", text):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            if any(marker in target for marker in ("<", ">", "*", "{", "}")):
                continue
            relative: str = target.split("#", 1)[0]
            if not relative:
                continue
            resolved: Path = (path.parent / relative).resolve()
            if not resolved.exists():
                missing.append(f"{path.relative_to(ROOT)} -> {target}")
    assert missing == []


def test_fabric_item_documentation_lists_current_items() -> None:
    """The item deployment guide lists every Notebook and Environment folder."""
    item_names: list[str] = sorted(
        {
            path.name
            for path in (ROOT / "fabric").rglob("*")
            if path.is_dir()
            and (path.name.endswith(".Notebook") or path.name.endswith(".Environment"))
        }
    )
    assert item_names
    text: str = _read("docs/fabric-item-deployment.md")
    missing: list[str] = [name for name in item_names if name not in text]
    assert missing == []


def test_replay_cadence_and_lease_values_are_consistent() -> None:
    """Replay/serving intervals and leases match code, notebooks and docs."""
    assert replay.DEFAULT_SLICE_MINUTES == 15
    assert replay.DEFAULT_LEASE_MINUTES == 15
    assert replay.DEFAULT_RETRY_CAP == 3
    assert watermark.DEFAULT_LEASE_MINUTES == 120
    assert schedule_forecast.DEFAULT_INTERVALS == {"serve": 60, "monitor": 60, "replay": 15}
    serve_notebook: str = _read("fabric/analytics/ml/Serve_Forecast.Notebook/notebook-content.py")
    replay_notebook: str = _read(
        "fabric/dataplatform/ops/Replay_Month.Notebook/notebook-content.py"
    )
    assert re.search(r"LEASE_MINUTES:\s*int\s*=\s*120", serve_notebook)
    assert re.search(r"LEASE_MINUTES:\s*int\s*=\s*15", replay_notebook)
    runbook: str = _normalized(_read("docs/runbook.md"))
    adr: str = _normalized(_read("docs/architecture-decisions.md"))
    assert "each simulated slot is 15 minutes wide" in runbook
    assert "replay ledger lease is 15 minutes" in runbook
    assert "serving watermark lease in `forecast_watermark` is 120 minutes" in runbook
    assert "serving watermark lease is 120 minutes" in adr
    assert "--interval 30" in runbook
    assert "--interval 30" in adr


def test_docs_do_not_contain_stale_status_claims() -> None:
    """Removed drift claims do not return to the current-state docs."""
    checks: dict[str, tuple[str, ...]] = {
        "README.md": ("remote deploy pending", "dashboard hosting (Render"),
        "docs/runbook.md": (
            "local today",
            "analytics notebooks are self-contained",
            "smoke, validation, training and serving",
        ),
        "docs/fabric-item-deployment.md": (
            "Monitoring (D10) and the August replay (D9) follow",
            "scopes the rules to `Train_Forecast` and `Serve_Forecast`",
        ),
        "docs/architecture-decisions.md": (
            "remote deploy pending",
            "August evaluation remains open",
            "August replay is still required",
        ),
        "docs/process-diagram.md": (
            "deploy pending",
            "Render config ready",
            "Dashboard hosting on Render (#87)",
        ),
    }
    for relative, phrases in checks.items():
        text: str = _normalized(_read(relative))
        for phrase in phrases:
            assert phrase not in text, f"{relative} still contains {phrase!r}"


def test_setup_docs_publish_environments_before_notebooks() -> None:
    """Setup, from-zero and analytics docs publish each Environment before notebooks."""
    runbook: str = _read("docs/runbook.md")
    setup: str = runbook.split("## Setup from scratch (verified)", 1)[1].split(
        "## Analytics consumer workspace (D33)", 1
    )[0]
    from_zero: str = runbook.split("## From zero to gold", 1)[1].split("### Rebuild gold only", 1)[
        0
    ]
    analytics: str = runbook.split("## Analytics consumer workspace (D33)", 1)[1].split(
        "## Forecast Environment (Runtime 2.0)", 1
    )[0]
    sections: tuple[tuple[str, str, str, str], ...] = (
        ("setup", setup, "dataplatform", "Notebook"),
        ("from zero to gold", from_zero, "dataplatform", "Notebook"),
        ("analytics consumer", analytics, "analytics", "Notebook"),
    )
    for label, text, profile, notebook in sections:
        environment_command: str = f"scripts/deploy.py --profile {profile} --types Environment"
        notebook_command: str = f"scripts/deploy.py --profile {profile} --types {notebook}"
        assert environment_command in text, f"{label} omits {environment_command}"
        assert notebook_command in text, f"{label} omits {notebook_command}"
        assert text.index(environment_command) < text.index(notebook_command), label
    agents: str = _normalized(_read("AGENTS.md"))
    for profile in ("dataplatform", "analytics"):
        assert f"scripts/deploy.py --profile {profile} --types Environment" in agents
    readme: str = _normalized(_read("README.md"))
    assert readme.index("just deploy analytics Environment") < readme.index(
        "just deploy analytics Notebook"
    )


def test_analytics_consumer_docs_describe_shared_environment() -> None:
    """Analytics docs describe thin shared-wheel callers and the monitoring notebook."""
    section: str = _normalized(
        _read("docs/runbook.md")
        .split("## Analytics consumer workspace (D33)", 1)[1]
        .split("## Forecast Environment (Runtime 2.0)", 1)[0]
    )
    assert "thin shared-wheel callers" in section
    assert "Forecast_Environment" in section
    assert "Files/_config/forecast.json" in section
    assert "self-contained" not in section
    notebooks: tuple[str, ...] = (
        "Analytics_Smoke",
        "Validate_Analytics",
        "Train_Forecast",
        "Serve_Forecast",
        "Monitor_Forecast",
    )
    for notebook in notebooks:
        assert notebook in section, notebook


def test_current_state_dates_and_claims_are_current() -> None:
    """Stale dates, horizon, runtime comments and open-item claims stay fixed."""
    runbook: str = _read("docs/runbook.md")
    updated: re.Match[str] | None = re.search(
        r"^- \*\*Updated\*\*: (\d{4}-\d{2}-\d{2})$", runbook, re.MULTILINE
    )
    assert updated is not None
    latest_entry: str = max(re.findall(r"^\| (\d{4}-\d{2}-\d{2}) \|", runbook, re.MULTILINE))
    assert updated.group(1) >= latest_entry
    stale: dict[str, tuple[str, ...]] = {
        "docs/fabric-item-deployment.md": ("docs, 2026-12-03.",),
        "docs/architecture-decisions.md": ("the product window is `H+1…H+168`",),
        "pyproject.toml": ("The Fabric runtime is not pinned yet",),
        "conf/analytics.toml": ("`ml` holds the lakehouse and the smoke notebook",),
        "odd/tasks/interval-calibration.md": ("PR #76 remains open",),
        "odd/tasks/notebook-functions-refactor.md": ("await separate authorization",),
        "README.md": ("#39/D26",),
    }
    for relative, phrases in stale.items():
        text: str = _normalized(_read(relative))
        for phrase in phrases:
            assert phrase not in text, f"{relative} still contains {phrase!r}"


def test_repository_inventories_list_modules_scripts_items_and_docs() -> None:
    """Module, script, item and docs inventories match the repository contents."""
    modules: list[str] = sorted(
        path.name for path in (ROOT / "src" / "fabric_forecast").glob("*.py")
    )
    assert modules
    runbook: str = _read("docs/runbook.md")
    missing_modules: list[str] = [name for name in modules if name not in runbook]
    assert missing_modules == [], f"docs/runbook.md omits modules: {missing_modules}"
    scripts: list[str] = sorted(path.name for path in (ROOT / "scripts").glob("*.py"))
    assert scripts
    for relative in ("AGENTS.md", "docs/runbook.md", "docs/architecture-decisions.md"):
        text: str = _read(relative)
        missing_scripts: list[str] = [name for name in scripts if name not in text]
        assert missing_scripts == [], f"{relative} omits scripts: {missing_scripts}"
    item_names: list[str] = sorted(
        {
            path.name.split(".", 1)[0]
            for path in (ROOT / "fabric").rglob("*")
            if path.is_dir()
            and (path.name.endswith(".Notebook") or path.name.endswith(".Environment"))
        }
    )
    assert item_names
    for relative in ("AGENTS.md", "docs/runbook.md", "docs/architecture-decisions.md"):
        text = _read(relative)
        missing_items: list[str] = [name for name in item_names if name not in text]
        assert missing_items == [], f"{relative} omits items: {missing_items}"
    # docs/drills/*.md are dated evidence records, not top-level docs index entries.
    docs: list[str] = sorted(path.name for path in (ROOT / "docs").glob("*.md"))
    assert docs
    readme: str = _read("README.md")
    missing_docs: list[str] = [f"docs/{name}" for name in docs if f"docs/{name}" not in readme]
    assert missing_docs == [], f"README.md omits docs: {missing_docs}"


def test_security_gate_docs_record_enforced_state_without_pending_todos() -> None:
    """Security docs record the enforced gates and no pending UI TODO."""
    runbook: str = _normalized(_read("docs/runbook.md"))
    adr: str = _normalized(_read("docs/architecture-decisions.md"))
    agents: str = _normalized(_read("AGENTS.md"))
    for text in (runbook, adr, agents):
        assert "Secret scan" in text
        assert "Lint, type-check and test" in text
    assert "28824092" in runbook
    assert "secret_scanning_push_protection" in runbook
    stale: tuple[str, ...] = (
        "not part of the `main: require CI` ruleset yet",
        "must be enabled once",
        "enable secret scanning + push protection and Dependabot alerts/security updates, and add",
        "Public-release security settings (manual, GitHub UI)",
    )
    for phrase in stale:
        assert phrase not in runbook, phrase
        assert phrase not in adr, phrase


def test_stale_odd_task_statuses_are_closed() -> None:
    """Replay, monitoring and Render task docs no longer claim old pending states."""
    replay_doc: str = _read("odd/tasks/august-replay.md")
    replay_rows: list[str] = [
        line for line in replay_doc.splitlines() if line.startswith(("| T3 |", "| T7 |"))
    ]
    assert len(replay_rows) == 2
    for row in replay_rows:
        assert "| done" in row
        assert "pending" not in row
        assert "partial" not in row
    monitoring_doc: str = _normalized(_read("odd/tasks/monitoring.md"))
    assert "blocked by the August replay" not in monitoring_doc
    assert "August holdout and the challenger dispatch stay pending" not in monitoring_doc
    assert "retained v5" in monitoring_doc
    render_doc: str = _normalized(_read("odd/tasks/render-deployment.md"))
    assert (
        "S6. Verification: local Docker build and static tests pass; the remote service is live at "
        "<https://fabric-forecast-dashboard.onrender.com> with `/_stcore/health` HTTP 200 and a "
        "successful SQL readiness probe."
    ) in render_doc
    hourly_doc: str = _read("odd/tasks/hourly-forecast.md")
    hourly_t3: str = next(line for line in hourly_doc.splitlines() if line.startswith("| T3 |"))
    assert "August pending" not in hourly_t3
