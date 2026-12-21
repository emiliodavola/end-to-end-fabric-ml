"""Tests for the guarded full Render + Fabric teardown."""

from __future__ import annotations

import io
import json
import subprocess
from email.message import Message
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
        """Return fake services.

        Returns:
            Result of ``list_services``.
        """
        self.events.append("render:list_services")
        return self.services

    def list_blueprints(self) -> list[dict[str, Any]]:
        """Return fake Blueprints.

        Returns:
            Result of ``list_blueprints``.
        """
        self.events.append("render:list_blueprints")
        return self.blueprints

    def get_blueprint(self, blueprint_id: str) -> dict[str, Any]:
        """Return fake Blueprint details.

        Args:
            blueprint_id: Value passed as ``blueprint_id``.

        Returns:
            Result of ``get_blueprint``.
        """
        self.events.append(f"render:get_blueprint:{blueprint_id}")
        return self.details[blueprint_id]

    def disconnect_blueprint(self, blueprint_id: str) -> bool:
        """Record a Blueprint disconnect.

        Args:
            blueprint_id: Value passed as ``blueprint_id``.

        Returns:
            Result of ``disconnect_blueprint``.
        """
        self.events.append(f"render:disconnect:{blueprint_id}")
        return True

    def delete_service(self, service_id: str) -> bool:
        """Record a service deletion, optionally failing.

        Args:
            service_id: Value passed as ``service_id``.

        Returns:
            Result of ``delete_service``.
        """
        self.events.append(f"render:delete:{service_id}")
        if self.fail_delete:
            raise destroy_all.RenderApiError("Render delete failed: HTTP 403", status=403)
        return True


def _proc(payload: dict[str, Any]) -> subprocess.CompletedProcess[str]:
    """Build a successful fake ``fab`` process.

    Args:
        payload: Payload value.

    Returns:
        Result of ``_proc``.
    """
    return subprocess.CompletedProcess(
        args=["fab"], returncode=0, stdout=json.dumps(payload), stderr=""
    )


def _runner(events: list[str]) -> destroy.fabric_cli.Runner:
    """Build a fake Fabric runner that records commands and reports presence.

    Args:
        events: Value passed as ``events``.

    Returns:
        Result of ``_runner``.
    """

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Run the fake command runner.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``run``.
        """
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
    """Build a fake client with one service and matching Blueprint.

    Args:
        events: Value passed as ``events``.
        include_resources: Value passed as ``include_resources``.
        fail_delete: Value passed as ``fail_delete``.

    Returns:
        Result of ``_fake_client``.
    """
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
    """The plan includes Render and validates Fabric workspaces in safe order.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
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
    """Blueprint resource membership is resolved via detail when missing.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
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
    """No Render service or Blueprint produces an empty no-op plan.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    client: FakeRenderClient = FakeRenderClient()
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(
        target="render", render_client=client
    )
    assert plan.render is not None and plan.render.empty
    assert "no-op" in plan.render.actions()[0]


def test_build_plan_rejects_duplicate_render_services(tmp_path: Path) -> None:
    """Ambiguous Render service names are refused.

    Args:
        tmp_path: Temporary directory fixture.
    """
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
    """Execution order is Render Blueprint, service, analytics, dataplatform.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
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


class _FakeResponse:
    """Minimal urlopen context manager for retry tests."""

    def __init__(self, payload: dict[str, Any]) -> None:
        """Initialize the test double.

        Args:
            payload: Payload value.
        """
        self._raw: bytes = json.dumps(payload).encode("utf-8")
        self.status: int = 200

    def __enter__(self) -> _FakeResponse:
        """Return the test double for context-manager use.

        Returns:
            Result of ``__enter__``.
        """
        return self

    def __exit__(self, *args: object) -> None:
        """Leave the context manager without suppressing exceptions.

        Args:
            *args: Arguments forwarded to the helper.
        """
        return None

    def read(self) -> bytes:
        """Return the stored file content.

        Returns:
            Result of ``read``.
        """
        return self._raw


def test_render_failure_stops_before_fabric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Render API failure stops, records the error and preserves the partial report.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    events: list[str] = []
    client: FakeRenderClient = _fake_client(events=events, fail_delete=True)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="all", render_client=client)
    events.clear()
    report: dict[str, Any] = destroy_all.execute(plan, render_client=client, runner=_runner(events))
    assert report["failed_step"] == "render"
    assert "Render delete failed" in report["error"]
    assert report["fabric"] == []
    assert not any(event.startswith("fabric:") for event in events)
    assert f"render:disconnect:{BLUEPRINT_ID}" in events
    assert f"render:delete:{SERVICE_ID}" in events


def test_fabric_failure_prints_partial_report(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A Fabric step failure stops later steps and still prints the partial report.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    events: list[str] = []

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Run the fake command runner.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``run``.
        """
        events.append(f"fabric:{' '.join(cmd[1:])}")
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        if "ws_analytics_dev" in " ".join(cmd):
            raise destroy_all.fabric_cli.FabricError("fabric rm failed")
        return _proc({"status": "Success", "result": {}})

    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="fabric")
    report: dict[str, Any] = destroy_all.execute(plan, runner=run)
    assert report["failed_step"] == "fabric:analytics"
    assert report["error"] == "fabric rm failed"
    assert report["fabric"][-1]["status"] == "failed"
    assert not any("ws_dataplatform_dev" in event for event in events)


def test_render_listing_fails_closed_at_page_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A full page of 100 Render objects is refused instead of silently truncated.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    client: destroy_all.RenderClient = destroy_all.RenderClient("token")
    rows: list[dict[str, Any]] = [{"id": f"srv-{index}", "name": "x"} for index in range(100)]
    monkeypatch.setattr(client, "_request", lambda method, path: (200, rows))
    with pytest.raises(destroy_all.RenderApiError):
        client.list_services()
    monkeypatch.setattr(client, "_request", lambda method, path: (200, rows[:50]))
    assert len(client.list_services()) == 50


def test_render_get_retries_429_and_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Idempotent GETs retry transient HTTP 429 and timeout errors.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    attempts: list[int] = []
    responses: list[object] = [
        destroy_all.urllib.error.HTTPError(
            "https://api.render.com/v1/services", 429, "slow down", Message(), io.BytesIO(b"")
        ),
        TimeoutError("timed out"),
        _FakeResponse({"services": []}),
    ]

    def fake_urlopen(request: object, timeout: float = 0.0) -> object:
        """Return a fake value for the test.

        Args:
            request: Pytest request fixture.
            timeout: Value passed as ``timeout``.

        Returns:
            Result of ``fake_urlopen``.
        """
        attempts.append(1)
        item: object = responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    sleeps: list[float] = []
    monkeypatch.setattr(destroy_all.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(destroy_all.time, "sleep", sleeps.append)
    client: destroy_all.RenderClient = destroy_all.RenderClient("token", retries=3, backoff=0.1)
    status_code: Any
    payload: Any
    status_code, payload = client._request("GET", "/services")
    assert status_code == 200 and payload == {"services": []}
    assert len(attempts) == 3 and len(sleeps) == 2
    assert all(value <= destroy_all.BACKOFF_MAX_SECONDS for value in sleeps)


def test_render_request_reports_exhausted_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Persistent timeouts become a clear RenderApiError after the bounded retries.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """

    def fake_urlopen(request: object, timeout: float = 0.0) -> object:
        """Return a fake value for the test.

        Args:
            request: Pytest request fixture.
            timeout: Value passed as ``timeout``.

        Returns:
            Result of ``fake_urlopen``.
        """
        raise TimeoutError("timed out")

    monkeypatch.setattr(destroy_all.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(destroy_all.time, "sleep", lambda _: None)
    client: destroy_all.RenderClient = destroy_all.RenderClient("token", retries=2, backoff=0.1)
    with pytest.raises(destroy_all.RenderApiError):
        client._request("GET", "/services")


def test_clean_params_removes_generated_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Generated parameter.yml files are removed after teardown.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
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
    """Dry-run returns 2; render target requires RENDER_API_KEY; fabric alone does not.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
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


def test_execute_records_os_error_from_fabric_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ``OSError`` from a Fabric teardown step is recorded in the partial report.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """

    def fail_execute(
        _plan: destroy.DestroyPlan,
        *,
        runner: destroy.fabric_cli.Runner | None = None,
    ) -> dict[str, Any]:
        """Raise the simulated OS error.

        Args:
            _plan: Teardown plan.
            runner: Fabric CLI runner.

        Returns:
            Never returns; raises ``OSError``.
        """
        raise OSError("parameter cleanup failed")

    monkeypatch.setattr(destroy_all.destroy, "execute", fail_execute)
    plan: destroy_all.FullTeardownPlan = destroy_all.build_plan(target="fabric")
    report: dict[str, Any] = destroy_all.execute(plan)
    assert report["failed_step"] == "fabric:analytics"
    assert report["error"] == "parameter cleanup failed"
    assert report["fabric"][-1]["status"] == "failed"


def test_main_prints_partial_report_when_parameter_unlink_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A parameter cleanup failure still prints the partial report and exits 1.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setattr(destroy, "ROOT", tmp_path)
    parameter_files: dict[str, Path] = {}
    for profile in ("analytics", "dataplatform"):
        path: Path = tmp_path / "fabric" / profile / "parameter.yml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x: y\n", encoding="utf-8")
        parameter_files[profile] = path
    original_unlink: Any = Path.unlink

    def fail_dataplatform_unlink(self: Path, missing_ok: bool = False) -> None:
        """Refuse to remove the dataplatform parameter file.

        Args:
            self: Path being removed.
            missing_ok: Whether a missing path is ignored.
        """
        if self == parameter_files["dataplatform"]:
            raise PermissionError("parameter file is locked")
        original_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(destroy_all.fabric_cli, "exists", lambda path, *, runner=None: False)
    monkeypatch.setattr(Path, "unlink", fail_dataplatform_unlink)
    result: int = destroy_all.main(["--target", "fabric", "--yes"])
    captured: Any = capsys.readouterr()
    assert result == 1
    report: dict[str, Any] = json.loads(captured.out[captured.out.index("{") :])
    assert report["failed_step"] == "fabric:dataplatform"
    assert "parameter file is locked" in report["error"]
    assert [item["workspace"] for item in report["fabric"]] == [
        "ws_analytics_dev",
        "ws_dataplatform_dev",
    ]
    assert report["fabric"][0]["parameter_removed"] is True
    assert report["fabric"][1]["profile"] == "dataplatform"
    assert report["fabric"][1]["status"] == "failed"
    assert report["fabric"][1]["parameter_removed"] is False
    assert "parameter file is locked" in captured.err
    assert parameter_files["dataplatform"].exists()


def test_main_missing_profile_file_returns_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A missing Fabric profile TOML returns exit code 1 with stderr output.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setattr(destroy, "CONFIG_DIR", tmp_path)
    result: int = destroy_all.main(["--target", "fabric", "--yes"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert "analytics.toml" in captured.err
    assert captured.out == ""


def test_main_missing_workspace_in_profile_returns_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A Fabric profile without ``workspace`` returns exit code 1 instead of ``SystemExit``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    (tmp_path / "analytics.toml").write_text('capacity = ""\n', encoding="utf-8")
    monkeypatch.setattr(destroy, "CONFIG_DIR", tmp_path)
    result: int = destroy_all.main(["--target", "fabric", "--yes"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert "workspace" in captured.err
    assert captured.out == ""


def test_main_execute_render_with_yes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """--yes executes the validated Render plan and prints the report.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setenv("RENDER_API_KEY", "fake-token")
    events: list[str] = []
    client: FakeRenderClient = _fake_client(events=events)
    monkeypatch.setattr(destroy_all, "RenderClient", lambda token: client)
    assert destroy_all.main(["--target", "render", "--yes"]) == 0
    output: str = capsys.readouterr().out
    report: dict[str, Any] = json.loads(output[output.index("{") :])
    assert report["render"]["service_removed"] is True
    assert f"render:delete:{SERVICE_ID}" in events


def test_render_client_rejects_empty_token_and_invalid_retry_settings() -> None:
    """The Render client refuses blank tokens and invalid retry settings."""
    for token in ("", "   "):
        with pytest.raises(ValueError, match="RENDER_API_KEY"):
            destroy_all.RenderClient(token)
    with pytest.raises(ValueError, match="retries"):
        destroy_all.RenderClient("token", retries=0)
    with pytest.raises(ValueError, match="backoff"):
        destroy_all.RenderClient("token", backoff=-0.1)


def test_render_client_rejects_malformed_ids_before_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Service and Blueprint IDs must carry their Render prefix before any HTTP call.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[str] = []

    def unexpected(method: str, path: str) -> tuple[int, Any]:
        """Record an unexpected request and fail the test.

        Args:
            method: HTTP method.
            path: API path.

        Returns:
            Never returns; raises ``AssertionError``.
        """
        calls.append(f"{method} {path}")
        raise AssertionError(f"unexpected request: {method} {path}")

    client: destroy_all.RenderClient = destroy_all.RenderClient("token")
    monkeypatch.setattr(client, "_request", unexpected)
    for bad_blueprint in ("srv-123", "../evil", "", "exs"):
        with pytest.raises(destroy_all.RenderApiError, match="invalid Blueprint ID"):
            client.disconnect_blueprint(bad_blueprint)
    for bad_service in ("exs-123", "../evil", "", "srv"):
        with pytest.raises(destroy_all.RenderApiError, match="invalid service ID"):
            client.delete_service(bad_service)
    assert calls == []


def test_render_client_quotes_valid_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Valid IDs are URL-quoted so separators cannot escape the intended path.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    seen: list[str] = []

    def fake_request(method: str, path: str) -> tuple[int, Any]:
        """Record the API path and return a successful delete status.

        Args:
            method: HTTP method.
            path: API path.

        Returns:
            A successful status and empty body.
        """
        seen.append(f"{method} {path}")
        return 200, None

    client: destroy_all.RenderClient = destroy_all.RenderClient("token")
    monkeypatch.setattr(client, "_request", fake_request)
    assert client.delete_service("srv-1/../x")
    assert client.disconnect_blueprint("exs-1?x")
    assert seen == [
        "DELETE /services/srv-1%2F..%2Fx",
        "DELETE /blueprints/exs-1%3Fx",
    ]
