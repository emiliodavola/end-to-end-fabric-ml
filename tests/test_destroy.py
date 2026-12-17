"""Tests for the guarded workspace teardown."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import destroy
import pytest


def _proc(
    payload: dict[str, object] | None = None,
    *,
    code: int = 0,
    stdout: str | None = None,
    stderr: str = "",
) -> subprocess.CompletedProcess[str]:
    """Build a completed process with a JSON payload."""
    text: str = stdout if stdout is not None else json.dumps(payload or {})
    return subprocess.CompletedProcess(args=["fab"], returncode=code, stdout=text, stderr=stderr)


def _runner(
    seen: list[list[str]],
    *,
    exists_message: str = "true",
    rm_code: int = 0,
) -> destroy.fabric_cli.Runner:
    """Build a fake runner that records commands."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        seen.append(cmd)
        if cmd[1] == "exists":
            return _proc({"result": {"message": exists_message}})
        return _proc({}, code=rm_code)

    return run


def test_build_plan_accepts_the_configured_workspace() -> None:
    """The profile workspace is accepted."""
    plan = destroy.build_plan(profile="dataplatform", workspace="ws_dataplatform_dev")
    assert plan.workspace_path == "ws_dataplatform_dev.Workspace"
    assert plan.commands() == [["rm", "ws_dataplatform_dev.Workspace", "-f"]]


def test_build_plan_rejects_a_mismatch() -> None:
    """A different workspace is refused unless explicitly allowed."""
    with pytest.raises(SystemExit):
        destroy.build_plan(profile="dataplatform", workspace="ws_analytics_dev")
    plan = destroy.build_plan(
        profile="dataplatform",
        workspace="ws_analytics_dev",
        allow_unlisted=True,
    )
    assert plan.workspace == "ws_analytics_dev"


def test_build_plan_rejects_invalid_profile_before_path_access() -> None:
    """Path separators and traversal in a profile name are refused."""
    for profile in ("../evil", "a/b", "a\\b", "..", "DataPlatform", ""):
        with pytest.raises(SystemExit):
            destroy.build_plan(profile=profile, workspace="ws_dataplatform_dev")


def test_build_plan_refuses_production_looking_unlisted_workspace() -> None:
    """Unlisted names without a _dev token need the dedicated production override."""
    with pytest.raises(SystemExit):
        destroy.build_plan(profile="dataplatform", workspace="ws_prod", allow_unlisted=True)
    plan = destroy.build_plan(
        profile="dataplatform",
        workspace="ws_prod",
        allow_unlisted=True,
        allow_production=True,
    )
    assert plan.workspace == "ws_prod"


def test_execute_does_not_report_absent_on_malformed_exists() -> None:
    """A malformed existence response raises instead of skipping deletion."""
    plan = destroy.build_plan(profile="dataplatform", workspace="ws_dataplatform_dev")
    with pytest.raises(destroy.fabric_cli.FabricError):
        destroy.execute(plan, runner=_runner([], exists_message="maybe"))


def test_execute_is_a_noop_when_absent() -> None:
    """An absent workspace removes nothing and exits cleanly."""
    seen: list[list[str]] = []
    plan = destroy.build_plan(profile="dataplatform", workspace="ws_dataplatform_dev")
    report = destroy.execute(plan, runner=_runner(seen, exists_message="false"))
    assert report["status"] == "absent"
    assert report["removed"] is False
    assert [cmd[1] for cmd in seen] == ["exists"]


def test_execute_removes_the_workspace() -> None:
    """A present workspace is removed with ``rm <path> -f``."""
    seen: list[list[str]] = []
    plan = destroy.build_plan(profile="dataplatform", workspace="ws_dataplatform_dev")
    report = destroy.execute(plan, runner=_runner(seen, exists_message="true"))
    assert report["status"] == "removed"
    assert report["removed"] is True
    assert ["fab", "rm", "ws_dataplatform_dev.Workspace", "-f", "--json"] in seen


def test_clean_params_removes_the_generated_file(tmp_path: Path) -> None:
    """``--clean-params`` removes a stale generated parameter file."""
    parameter = tmp_path / "parameter.yml"
    parameter.write_text("x: y\n", encoding="utf-8")
    plan = destroy.DestroyPlan(
        profile="dataplatform",
        workspace="ws_dataplatform_dev",
        parameter_file=parameter,
        clean_params=True,
    )
    report = destroy.execute(plan, runner=_runner([], exists_message="false"))
    assert report["parameter_removed"] is True
    assert not parameter.exists()


def test_main_refuses_without_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without ``--yes`` the plan is printed and execution is skipped."""
    called: list[object] = []

    def fake_execute(plan: destroy.DestroyPlan) -> dict[str, object]:
        called.append(plan)
        return {}

    monkeypatch.setattr(destroy, "execute", fake_execute)
    assert destroy.main(["--workspace", "ws_dataplatform_dev"]) == destroy.EXIT_PLAN
    assert called == []


def test_main_executes_with_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    """``--yes`` runs the validated plan."""
    called: list[destroy.DestroyPlan] = []

    def fake_execute(plan: destroy.DestroyPlan) -> dict[str, object]:
        called.append(plan)
        return {"status": "removed"}

    monkeypatch.setattr(destroy, "execute", fake_execute)
    assert destroy.main(["--workspace", "ws_dataplatform_dev", "--yes"]) == 0
    assert len(called) == 1
    assert called[0].workspace == "ws_dataplatform_dev"
