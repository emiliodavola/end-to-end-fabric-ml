"""Guarded full teardown of the Render dashboard and Fabric workspaces.

Dry-run by default: without ``--yes`` it prints the plan and exits ``2``.
With ``--yes`` it disconnects the Render Blueprint, deletes the Render web
service, destroys the Fabric ``analytics`` then ``dataplatform`` workspaces and
removes the generated ``fabric/<profile>/parameter.yml`` files. The Fabric
capacity and the GitHub repository are never touched.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

import destroy
import fabric_cli

ROOT: Any = destroy.ROOT
RENDER_API_BASE: str = "https://api.render.com/v1"
DEFAULT_RENDER_SERVICE_NAME: str = "fabric-forecast-dashboard"
FABRIC_PROFILES: tuple[str, ...] = ("analytics", "dataplatform")
TARGETS: tuple[str, ...] = ("all", "render", "fabric")
EXIT_PLAN: int = destroy.EXIT_PLAN


class RenderApiError(RuntimeError):
    """A Render API request or payload failed.

    Attributes:
        status: HTTP status code when an HTTP response was received.
    """

    def __init__(self, message: str, *, status: int | None = None) -> None:
        """Construct the error.

        Args:
            message: Human-readable failure description.
            status: Optional HTTP status code.
        """
        super().__init__(message)
        self.status: int | None = status


@dataclass(frozen=True)
class RenderPlan:
    """Validated Render teardown target.

    Attributes:
        service_name: Render service name to look up.
        service_id: Discovered Render service ID, if present.
        blueprint_id: Discovered Render Blueprint ID, if present.
        blueprint_name: Discovered Render Blueprint name, if present.
    """

    service_name: str
    service_id: str | None = None
    blueprint_id: str | None = None
    blueprint_name: str | None = None

    @property
    def empty(self) -> bool:
        """Return whether no Render resource matched.

        Returns:
            ``True`` when neither service nor Blueprint was found.
        """
        return self.service_id is None and self.blueprint_id is None

    def actions(self) -> list[str]:
        """Describe the Render operations in execution order.

        Returns:
            Disconnect Blueprint first, then delete service; or a no-op note.
        """
        actions: list[str] = []
        if self.blueprint_id is not None:
            actions.append(
                f"disconnect Blueprint {self.blueprint_id} ({self.blueprint_name or 'unnamed'})"
            )
        if self.service_id is not None:
            actions.append(f"delete Render service {self.service_id} ({self.service_name})")
        if not actions:
            actions.append(
                f"no Render service or Blueprint named {self.service_name!r} found (no-op)"
            )
        return actions


@dataclass(frozen=True)
class FullTeardownPlan:
    """The complete validated Render + Fabric teardown plan.

    Attributes:
        target: One of ``all``, ``render`` or ``fabric``.
        render: Render plan when included; ``None`` for Fabric-only teardown.
        fabric: Fabric workspace plans in execution order.
    """

    target: str
    render: RenderPlan | None
    fabric: tuple[destroy.DestroyPlan, ...]


def _items(payload: Any, collection_key: str, item_key: str) -> list[dict[str, Any]]:
    """Extract a list of objects from Render API list payloads.

    Args:
        payload: Parsed JSON payload; a list or an object wrapping one.
        collection_key: Wrapper key such as ``services`` or ``blueprints``.
        item_key: Nested item key such as ``service`` or ``blueprint``.

    Returns:
        The normalized list of objects.

    Raises:
        RenderApiError: If the payload is malformed.
    """
    if isinstance(payload, list):
        rows: list[Any] = payload
    elif isinstance(payload, dict):
        candidate: Any = payload.get(collection_key)
        if candidate is None:
            candidate = payload.get("data")
        if candidate is None:
            candidate = payload.get("items")
        if not isinstance(candidate, list):
            raise RenderApiError(f"malformed Render API list payload for {collection_key!r}")
        rows = candidate
    else:
        raise RenderApiError(f"malformed Render API list payload for {collection_key!r}")
    result: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            raise RenderApiError(f"malformed Render API item for {collection_key!r}")
        nested: Any = row.get(item_key)
        result.append(nested if isinstance(nested, dict) else row)
    return result


class RenderClient:
    """Minimal Render REST client used by the teardown command.

    The token is read from ``RENDER_API_KEY`` by the caller and never logged.
    """

    def __init__(
        self,
        token: str,
        *,
        base_url: str = RENDER_API_BASE,
        timeout: float = 30.0,
    ) -> None:
        """Build the client.

        Args:
            token: Render API token.
            base_url: Render API base URL.
            timeout: Request timeout in seconds.

        Raises:
            ValueError: If the token is empty.
        """
        if not token.strip():
            raise ValueError("RENDER_API_KEY must not be empty")
        self._token: str = token.strip()
        self._base_url: str = base_url.rstrip("/")
        self._timeout: float = timeout

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> tuple[int, Any]:
        """Perform one Render API request.

        Args:
            method: HTTP method.
            path: API path beginning with ``/``.
            payload: Optional JSON body.

        Returns:
            ``(status, parsed_json_or_None)``.

        Raises:
            RenderApiError: On network, HTTP or JSON failures.
        """
        data: bytes | None = None if payload is None else json.dumps(payload).encode("utf-8")
        request: urllib.request.Request = urllib.request.Request(
            f"{self._base_url}{path}",
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {self._token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as response:
                status: int = int(response.status)
                raw: bytes = response.read()
        except urllib.error.HTTPError as exc:
            body: str = exc.read().decode("utf-8", errors="replace")
            raise RenderApiError(
                f"Render API {method} {path} failed: HTTP {exc.code} {body[:300]}",
                status=int(exc.code),
            ) from exc
        except urllib.error.URLError as exc:
            raise RenderApiError(f"Render API {method} {path} failed: {exc.reason}") from exc
        if not raw:
            return status, None
        try:
            parsed: Any = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RenderApiError(f"Render API {method} {path} returned invalid JSON") from exc
        return status, parsed

    def list_services(self) -> list[dict[str, Any]]:
        """List services visible to the token's workspace.

        Returns:
            Normalized service objects.

        Raises:
            RenderApiError: On an HTTP or payload failure.
        """
        _status, payload = self._request("GET", "/services?limit=100")
        return _items(payload, "services", "service")

    def list_blueprints(self) -> list[dict[str, Any]]:
        """List Blueprints visible to the token's workspace.

        Returns:
            Normalized Blueprint objects.

        Raises:
            RenderApiError: On an HTTP or payload failure.
        """
        _status, payload = self._request("GET", "/blueprints?limit=100")
        return _items(payload, "blueprints", "blueprint")

    def get_blueprint(self, blueprint_id: str) -> dict[str, Any]:
        """Retrieve one Blueprint with its resources.

        Args:
            blueprint_id: Render Blueprint ID (``exs-...``).

        Returns:
            The Blueprint object.

        Raises:
            RenderApiError: On an HTTP or payload failure.
        """
        _status, payload = self._request("GET", f"/blueprints/{urllib.parse.quote(blueprint_id)}")
        if isinstance(payload, dict) and isinstance(payload.get("blueprint"), dict):
            return payload["blueprint"]
        if not isinstance(payload, dict):
            raise RenderApiError(f"malformed Blueprint payload for {blueprint_id!r}")
        return payload

    def _delete(self, path: str) -> bool:
        """Delete a Render resource, treating HTTP 404 as already absent.

        Args:
            path: Resource path.

        Returns:
            ``True`` when a deletion was accepted, ``False`` for 404.

        Raises:
            RenderApiError: On any other failure.
        """
        try:
            status, _payload = self._request("DELETE", path)
        except RenderApiError as exc:
            if exc.status == 404:
                return False
            raise
        return status in (200, 202, 204)

    def disconnect_blueprint(self, blueprint_id: str) -> bool:
        """Disconnect a Blueprint so it stops managing/recreating services.

        Args:
            blueprint_id: Render Blueprint ID.

        Returns:
            ``True`` when disconnected, ``False`` when already absent.
        """
        if not blueprint_id.startswith("exs-"):
            raise RenderApiError(f"refusing invalid Blueprint ID {blueprint_id!r}")
        return self._delete(f"/blueprints/{urllib.parse.quote(blueprint_id)}")

    def delete_service(self, service_id: str) -> bool:
        """Delete a Render service.

        Args:
            service_id: Render service ID (``srv-...``).

        Returns:
            ``True`` when deleted, ``False`` when already absent.
        """
        if not service_id.startswith("srv-"):
            raise RenderApiError(f"refusing invalid service ID {service_id!r}")
        return self._delete(f"/services/{urllib.parse.quote(service_id)}")


def discover_render_plan(client: RenderClient, service_name: str) -> RenderPlan:
    """Find the service and Blueprint for a Render teardown.

    Args:
        client: Render API client.
        service_name: Exact Render service name.

    Returns:
        The Render plan; absent resources produce an empty plan.

    Raises:
        RenderApiError: If multiple services/Blueprints match or the API fails.
    """
    services: list[dict[str, Any]] = client.list_services()
    matches: list[dict[str, Any]] = [
        item for item in services if str(item.get("name", "")) == service_name
    ]
    if len(matches) > 1:
        raise RenderApiError(f"multiple Render services named {service_name!r}")
    service: dict[str, Any] | None = matches[0] if matches else None
    service_id: str | None = str(service["id"]) if service and service.get("id") else None

    blueprints: list[dict[str, Any]] = client.list_blueprints()
    matched: dict[str, dict[str, Any]] = {}
    for blueprint in blueprints:
        candidate_id: str | None = str(blueprint["id"]) if blueprint.get("id") else None
        if candidate_id is None:
            continue
        name_matches: bool = str(blueprint.get("name", "")) == service_name
        resource_matches: bool = False
        if service_id is not None:
            resources: Any = blueprint.get("resources")
            if not isinstance(resources, list):
                detail: dict[str, Any] = client.get_blueprint(candidate_id)
                resources = detail.get("resources")
            if isinstance(resources, list):
                resource_matches = any(
                    isinstance(resource, dict) and str(resource.get("id")) == service_id
                    for resource in resources
                )
        if resource_matches or (service_id is None and name_matches):
            matched[candidate_id] = blueprint
    if len(matched) > 1:
        raise RenderApiError(f"multiple Render Blueprints match service {service_name!r}")
    matched_id: str | None = next(iter(matched), None)
    blueprint_name: str | None = (
        str(matched[matched_id].get("name", "")) if matched_id is not None else None
    )
    return RenderPlan(
        service_name=service_name,
        service_id=service_id,
        blueprint_id=matched_id,
        blueprint_name=blueprint_name,
    )


def build_plan(
    *,
    target: str = "all",
    render_client: RenderClient | None = None,
    service_name: str = DEFAULT_RENDER_SERVICE_NAME,
    fabric_profiles: tuple[str, ...] = FABRIC_PROFILES,
    clean_params: bool = True,
) -> FullTeardownPlan:
    """Validate and build the full teardown plan.

    Args:
        target: One of ``all``, ``render`` or ``fabric``.
        render_client: Render client required when Render is included.
        service_name: Exact Render service name to find.
        fabric_profiles: Fabric profiles in destruction order.
        clean_params: Remove generated ``parameter.yml`` files after teardown.

    Returns:
        The validated teardown plan.

    Raises:
        SystemExit: If the target is invalid, the Render client is missing for a
            Render target, or a Fabric profile/workspace is not configured.
    """
    if target not in TARGETS:
        raise SystemExit(f"unknown target {target!r}; choose from {', '.join(TARGETS)}")
    render_plan: RenderPlan | None = None
    if target in ("all", "render"):
        if render_client is None:
            raise SystemExit("RENDER_API_KEY is required for Render teardown")
        render_plan = discover_render_plan(render_client, service_name)
    fabric_plans: list[destroy.DestroyPlan] = []
    if target in ("all", "fabric"):
        for profile in fabric_profiles:
            workspace: str = destroy.load_workspace(profile)
            fabric_plans.append(
                destroy.build_plan(
                    profile=profile,
                    workspace=workspace,
                    clean_params=clean_params,
                )
            )
    return FullTeardownPlan(target=target, render=render_plan, fabric=tuple(fabric_plans))


def execute(
    plan: FullTeardownPlan,
    *,
    render_client: RenderClient | None = None,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any]:
    """Execute a confirmed teardown plan.

    Render actions run first (Blueprint disconnect then service delete), then
    Fabric analytics, then dataplatform. Absent resources are no-ops.

    Args:
        plan: Validated teardown plan.
        render_client: Render client when Render actions are present.
        runner: Fabric CLI runner; defaults to the real CLI.

    Returns:
        A JSON-serializable execution report.

    Raises:
        ValueError: If a Render plan exists without a Render client.
        RenderApiError: If Render deletion fails.
        fabric_cli.FabricError: If Fabric teardown fails.
    """
    report: dict[str, Any] = {"target": plan.target, "render": None, "fabric": []}
    if plan.render is not None:
        if render_client is None:
            raise ValueError("render_client is required for Render teardown")
        render_report: dict[str, Any] = {
            "service_name": plan.render.service_name,
            "service_id": plan.render.service_id,
            "service_removed": False,
            "blueprint_id": plan.render.blueprint_id,
            "blueprint_removed": False,
        }
        if plan.render.blueprint_id is not None:
            render_report["blueprint_removed"] = bool(
                render_client.disconnect_blueprint(plan.render.blueprint_id)
            )
        if plan.render.service_id is not None:
            render_report["service_removed"] = bool(
                render_client.delete_service(plan.render.service_id)
            )
        report["render"] = render_report
    for fabric_plan in plan.fabric:
        report["fabric"].append(destroy.execute(fabric_plan, runner=runner))
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Guarded full teardown of the Render dashboard and Fabric workspaces."
    )
    parser.add_argument(
        "--target",
        choices=TARGETS,
        default="all",
        help="Teardown target (default: all)",
    )
    parser.add_argument(
        "--render-service-name",
        default=DEFAULT_RENDER_SERVICE_NAME,
        help="Exact Render service name to find",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Execute the teardown; without it the plan is printed and nothing changes",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Print the plan or execute it.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, ``2`` when not confirmed, and ``1`` on an API/CLI
        error or missing Render credential for a Render target.
    """
    args: argparse.Namespace = parse_args(argv)
    target: str = str(args.target)
    render_client: RenderClient | None = None
    if target in ("all", "render"):
        token: str = os.environ.get("RENDER_API_KEY", "").strip()
        if not token:
            sys.stderr.write(
                "RENDER_API_KEY is required for Render teardown; set it or use --target fabric\n"
            )
            return 1
        render_client = RenderClient(token)
    try:
        plan: FullTeardownPlan = build_plan(
            target=target,
            render_client=render_client,
            service_name=str(args.render_service_name),
        )
    except RenderApiError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    print(f"target: {plan.target}")
    if plan.render is not None:
        print("render:")
        for action in plan.render.actions():
            print(f"  {action}")
    if plan.fabric:
        print("fabric (in this order):")
        for fabric_plan in plan.fabric:
            print(f"  profile: {fabric_plan.profile}")
            print(f"  workspace: {fabric_plan.workspace_path}")
            for command in fabric_plan.commands():
                print(f"    command: fab {' '.join(command)}")
            if fabric_plan.clean_params:
                print(f"    parameter file: {fabric_plan.parameter_file} (remove)")
    print(
        "note: the Fabric capacity and the GitHub repository are not modified; "
        "a deleted onrender.com slug cannot be reused."
    )
    if not args.yes:
        print("refusing to destroy without --yes")
        return EXIT_PLAN
    try:
        report: dict[str, Any] = execute(plan, render_client=render_client)
    except (RenderApiError, fabric_cli.FabricError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    sys.stdout.write(json.dumps(report, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
