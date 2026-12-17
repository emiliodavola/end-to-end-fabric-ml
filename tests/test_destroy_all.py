"""Tests for the guarded full Render + Fabric teardown."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import destroy
import destroy_all
import pytest

SERVICE_ID: str = "srv-test-dashboard"
BLUEPRINT_ID: str = "exs-testblueprint00000001"


class FakeRenderClient(destroy_all.RenderClient):
    """In-memory Render client for teardown tests."""

    def __init__(
        self,
        *,
        services: list[dict[str, Any]] | None = None,
        blueprints: list[dict[str, Any]] | None = None,
        details: dict[str, dict[str, Any]] | None = None,
        fail_delete: bool = False,
        events: list[str] | None = None,
    ) -> None:
        """Store fake resources.

        Args:
            services: Services returned by list_services.
            blueprints: Blueprints returned by list_blueprints.
            details: Blueprint details by ID.
            fail_delete: Raise a RenderApiError on service delete.
            events: Optional shared call log.
        """
        self.services: list[dict[str, Any]] = services or []
        self.blueprints: list[dict[str, Any]] = blueprints or []
        self.details: dict[str, dict[str, Any]] = details or {}
        self.fail_delete: bool = fail_delete
        self.events: list[str] = events if events is not None else []
        self.calls: list[str] = self.events

    def list_services(self) -> list[dict[str, Any]]:
        """Return fake services."""
        self.events.append("render:list_services")
        return self.services

    def list_blueprints(self) -> list[dict[str, Any]]:
        """Return fake Blueprints."""
        self.events.append("render:list_blueprints")
        return self.blueprints

    def get_blueprint(self, blueprint_id: str) -> dict[str, Any]:
        """Return fake Blueprint details."""
        self.events.append(f"render:get_blueprint:{blueprint_id}")
        return self.details[blueprint_id]

    def disconnect_blueprint(self, blueprint_id: str) -> bool:
        """Record a Blueprint disconnect."""
        self.events.append(f"render:disconnect:{blueprint_id}")
        return True

    def delete_service(self, service_id: str) -> bool:
        """Record a service deletion, optionally failing."""
        self.events.append(f"render:delete:{service_id}")
        if self.fail_delete:
            raise destroy_all.RenderApiError("Render delete failed: HTTP 403", status=403)
        return True


def _proc(payload: dict[str, Any]) -> subprocess.CompletedProcess[str]:
    """Build a successful fake ``fab`` process."""
    return subprocess.CompletedProcess(
        args=["fab"], returncode=0, stdout=json.dumps(payload), stderr=""
    )


def _runner(events: list[str]) -> destroy.fabric_cli.Runner:
    """Build a fake Fabric runner that records commands and reports presence."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        events.append(f"fabric:{' '.join(cmd[1:])}")
        if len(cmd) > 1 and cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        return _proc({"status": "Success", "result": {}})

    return run


def _fake_client(
    *,
    events: list[str] | None = None,
    include_resources: bool = False,
    fail_delete: bool = False,
) -> FakeRenderClient:
    """Build a fake client with one service and matching Blueprint."""
    blueprint: dict[str, Any] = {"id": BLUEPRINT_ID, "name": "fabric-forecast-dashboard"}
    details: dict[str, dict[str, Any]] = {
        BLUEPRINT_ID: {
            "id": BLUEPRINT_ID,
            "name": "fabric-forecast-dashboard",
            "resources": [{"id": SERVICE_ID, "name": "fabric-forecast-dashboard"}],
        }
    }
    if include_resources:
        blueprint["resources"] = details[BLUEPRINT_ID]["resources"]
    return FakeRenderClient(
        services=[{"id": SERVICE_ID, "name": "fabric-forecast-dashboard"}],
        blueprints=[blueprint],
        details=details,
        fail_delete=fail_delete,
        events=events,
    )


def test_build_plan_discovers_render_and_orders_fabric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The plan includes Render and validates Fabric workspaces in safe order."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    client: FakeRenderClient = _fake_client()
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="all", render_client=client)
    assert plan.render is not None
    assert plan.render.service_id == SERVICE_ID
    assert plan.render.blueprint_id == BLUEPRINT_ID
    assert plan.render.actions() == [
        f"disconnect Blueprint {BLUEPRINT_ID} (fabric-forecast-dashboard)",
        f"delete Render service {SERVICE_ID} (fabric-forecast-dashboard)",
    ]
    assert [item.profile for item in plan.fabric] == ["analytics", "dataplatform"]
    assert [item.workspace for item in plan.fabric] == [
        "ws_analytics_dev",
        "ws_dataplatform_dev",
    ]
    assert all(item.clean_params for item in plan.fabric)


def test_discover_render_plan_fetches_blueprint_detail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Blueprint resource membership is resolved via detail when missing."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    client: FakeRenderClient = _fake_client(include_resources=False)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(
        target="render", render_client=client
    )
    assert plan.render is not None
    assert plan.render.blueprint_id == BLUEPRINT_ID
    assert f"render:get_blueprint:{BLUEPRINT_ID}" in client.events
    assert plan.fabric == ()


def test_build_plan_render_absent_is_empty_noop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No Render service or Blueprint produces an empty no-op plan."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    client: FakeRenderClient = FakeRenderClient()
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(
        target="render", render_client=client
    )
    assert plan.render is not None and plan.render.empty
    assert "no-op" in plan.render.actions()[0]


def test_build_plan_rejects_duplicate_render_services(tmp_path: Path) -> None:
    """Ambiguous Render service names are refused."""
    client: FakeRenderClient = FakeRenderClient(
        services=[
            {"id": "srv-a", "name": "fabric-forecast-dashboard"},
            {"id": "srv-b", "name": "fabric-forecast-dashboard"},
        ]
    )
    with pytest.raises(destroy_all.RenderApiError):
        destroy_all.build_plan(target="render", render_client=client)


def test_items_rejects_malformed_render_payload() -> None:
    """Malformed list payloads fail closed."""
    with pytest.raises(destroy_all.RenderApiError):
        destroy_all._items({"unexpected": []}, "services", "service")


def test_execute_order_and_idempotent_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Execution order is Render Blueprint, service, analytics, dataplatform."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    events: list[str] = []
    client: FakeRenderClient = _fake_client(events=events)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="all", render_client=client)
    events.clear()
    report: dict[str, Any] = destroy_all.execute(plan, render_client=client, runner=_runner(events))
    assert report["render"]["blueprint_removed"] is True
    assert report["render"]["service_removed"] is True
    assert [item["workspace"] for item in report["fabric"]] == [
        "ws_analytics_dev",
        "ws_dataplatform_dev",
    ]
    assert all(item["status"] == "removed" for item in report["fabric"])
    assert events.index(f"render:disconnect:{BLUEPRINT_ID}") < events.index(
        f"render:delete:{SERVICE_ID}"
    )
    assert events.index(f"render:delete:{SERVICE_ID}") < events.index(
        "fabric:exists ws_analytics_dev.Workspace --json"
    )
    assert events.index("fabric:rm ws_analytics_dev.Workspace -f --json") < events.index(
        "fabric:rm ws_dataplatform_dev.Workspace -f --json"
    )
    absent_plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(
        target="render", render_client=FakeRenderClient()
    )
    absent_report: dict[str, Any] = destroy_all.execute(
        absent_plan, render_client=FakeRenderClient()
    )
    assert absent_report["render"]["service_removed"] is False
    assert absent_report["render"]["blueprint_removed"] is False


def test_render_failure_stops_before_fabric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Render API failure prevents any Fabric mutation."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    events: list[str] = []
    client: FakeRenderClient = _fake_client(events=events, fail_delete=True)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="all", render_client=client)
    events.clear()
    with pytest.raises(destroy_all.RenderApiError):
        destroy_all.execute(plan, render_client=client, runner=_runner(events))
    assert not any(event.startswith("fabric:") for event in events)
    assert f"render:disconnect:{BLUEPRINT_ID}" in events
    assert f"render:delete:{SERVICE_ID}" in events


def test_clean_params_removes_generated_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Generated parameter.yml files are removed after teardown."""
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    param_files: list[Path] = []
    for profile in ("analytics", "dataplatform"):
        path: Path = tmp_path / "fabric" / profile / "parameter.yml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x: y\n", encoding="utf-8")
        param_files.append(path)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="fabric")
    report: dict[str, Any] = destroy_all.execute(plan, runner=_runner([]))
    assert all(item["parameter_removed"] for item in report["fabric"])
    assert not any(path.exists() for path in param_files)


def test_main_dry_run_and_yes_without_key(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Dry-run returns 2; render target requires RENDER_API_KEY; fabric alone does not."""
    monkeypatch.setenv("RENDER_API_KEY", "fake-token")
    monkeypatch.setattr(destroy_all, "RenderClient", lambda token: _fake_client())
    assert destroy_all.main(["--target", "render"]) == destroy_all.EXIT_PLAN
    output: str = capsys.readouterr().out
    assert "disconnect Blueprint" in output
    assert "refusing to destroy without --yes" in output

    monkeypatch.delenv("RENDER_API_KEY", raising=False)
    assert destroy_all.main(["--target", "render"]) == 1
    assert "RENDER_API_KEY is required" in capsys.readouterr().err
    assert destroy_all.main(["--target", "fabric"]) == destroy_all.EXIT_PLAN
    assert "ws_analytics_dev.Workspace" in capsys.readouterr().out


def test_main_execute_render_with_yes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """--yes executes the validated Render plan and prints the report."""
    monkeypatch.setenv("RENDER_API_KEY", "fake-token")
    events: list[str] = []
    client: FakeRenderClient = _fake_client(events=events)
    monkeypatch.setattr(destroy_all, "RenderClient", lambda token: client)
    assert destroy_all.main(["--target", "render", "--yes"]) == 0
    output: str = capsys.readouterr().out
    report: dict[str, Any] = json.loads(output[output.index("{") :])
    assert report["render"]["service_removed"] is True
    assert f"render:delete:{SERVICE_ID}" in events
