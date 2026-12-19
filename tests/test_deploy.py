"""Tests for the idempotent ``fabric-cicd`` deployment script."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import deploy
import pytest


def test_parse_args_defaults() -> None:
    """The deploy defaults target the Notebook type, DEV and dataplatform."""
    args: Any = deploy.parse_args([])
    assert args.environment == "DEV"
    assert args.profile == "dataplatform"
    assert deploy.parse_types(str(args.types)) == ["Notebook"]


def test_profile_root_is_under_fabric() -> None:
    """The analytics profile will live next to dataplatform under fabric/."""
    assert deploy.profile_root("analytics") == deploy.ROOT / "fabric" / "analytics"


def test_deploy_rejects_profile_traversal_before_path_access() -> None:
    """Separators and traversal in a profile name are refused."""
    for profile in ("../evil", "a/b", "a\\b", "..", "DataPlatform", ""):
        with pytest.raises(ValueError, match="invalid profile"):
            deploy.profile_root(profile)
        with pytest.raises(ValueError, match="invalid profile"):
            deploy.load_config(profile)
    with pytest.raises(SystemExit, match="invalid profile"):
        deploy.main(["--profile", "../evil"])


def test_parse_types_splits_and_strips() -> None:
    """A comma-separated item-type list is split and trimmed."""
    assert deploy.parse_types(" Notebook , Lakehouse ") == ["Notebook", "Lakehouse"]


def test_parse_types_rejects_empty() -> None:
    """An empty item-type list is an error, not a full-workspace guess."""
    with pytest.raises(SystemExit):
        deploy.parse_types(" , ")


def test_clean_generated_caches_removes_pycache_and_bytecode(tmp_path: Path) -> None:
    """Local Python caches are removed before publication.

    Args:
        tmp_path: Temporary directory fixture.
    """
    item: Path = tmp_path / "Item.Notebook"
    cache: Path = item / "__pycache__"
    cache.mkdir(parents=True)
    (cache / "notebook-content.cpython-312.pyc").write_bytes(b"cache")
    stray: Path = item / "stray.pyc"
    stray.write_bytes(b"stray")

    assert deploy.clean_generated_caches(tmp_path) == 2
    assert not cache.exists()
    assert not stray.exists()


def test_azure_cli_hint_reports_missing_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing az with no service-principal variables produces a hint.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    hint: str | None = deploy.azure_cli_hint({})
    assert hint is not None
    assert "az" in hint


def test_azure_cli_hint_is_quiet_with_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    """An az on PATH suppresses the hint.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(deploy.shutil, "which", lambda _: "az")
    assert deploy.azure_cli_hint({}) is None


def test_azure_cli_dirs_reads_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The CLI root comes from ProgramFiles, not a hardcoded drive.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    candidate: Path = tmp_path.joinpath(*deploy.AZURE_CLI_SUBPATH)
    candidate.mkdir(parents=True)
    monkeypatch.setattr(deploy.os, "environ", {"ProgramFiles": str(tmp_path)})
    assert deploy.azure_cli_dirs() == [candidate]


def test_ensure_azure_cli_on_path_adds_discovered_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A discovered CLI directory is prepended when az is missing.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    (tmp_path / "az.cmd").write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "azure_cli_dirs", lambda: [tmp_path])
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    monkeypatch.setattr(deploy.os, "environ", {"PATH": "C:\\Windows"})
    assert deploy.ensure_azure_cli_on_path() is True
    assert deploy.os.environ["PATH"].startswith(str(tmp_path))


def test_ensure_azure_cli_on_path_skips_when_az_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An az already on PATH is left untouched.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(deploy.shutil, "which", lambda _: "az")
    assert deploy.ensure_azure_cli_on_path() is False


def test_ensure_azure_cli_on_path_skips_when_no_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No discovered directory leaves PATH untouched.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(deploy, "azure_cli_dirs", lambda: [])
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    assert deploy.ensure_azure_cli_on_path() is False


def test_workspace_options_uses_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Options come from config and point at the dataplatform profile root.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    options: dict[str, Any] = deploy.workspace_options(
        {"workspace": "ws_test"}, environment="DEV", item_types=["Notebook"]
    )
    assert options["workspace_name"] == "ws_test"
    assert options["environment"] == "DEV"
    assert options["item_type_in_scope"] == ["Notebook"]
    assert Path(str(options["repository_directory"])).name == "dataplatform"


def test_workspace_options_requires_parameter_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing generated parameter file is an error.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    fabric_dir: Path = tmp_path / "fabric"
    fabric_dir.mkdir()
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    with pytest.raises(SystemExit):
        deploy.workspace_options(
            {"workspace": "ws_test"}, environment="DEV", item_types=["Notebook"]
        )


def test_workspace_options_requires_workspace() -> None:
    """A missing workspace name is an error."""
    with pytest.raises(SystemExit):
        deploy.workspace_options({}, environment="DEV", item_types=["Notebook"])


def test_validate_parameter_file_rejects_missing_environment_key(tmp_path: Path) -> None:
    """A rule without the requested environment key fails before publishing.

    Args:
        tmp_path: Temporary directory fixture.
    """
    path: Path = tmp_path / "parameter.yml"
    path.write_text(
        "find_replace:\n  - find_value: abc\n    replace_value:\n      PROD: xyz\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit):
        deploy.validate_parameter_file(path, "DEV")
    deploy.validate_parameter_file(path, "PROD")


def test_main_rejects_workspace_override_conflicting_with_parameter_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A --workspace override that differs from the profile is refused.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_test"})
    published: list[object] = []
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    with pytest.raises(SystemExit):
        deploy.main(["--workspace", "ws_other"])
    assert published == []


def test_workspace_options_validates_environment_key(tmp_path: Path) -> None:
    """The workspace options reject a parameter file lacking the environment key.

    Args:
        tmp_path: Temporary directory fixture.
    """
    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text(
        "find_replace:\n  - find_value: abc\n    replace_value:\n      PROD: xyz\n",
        encoding="utf-8",
    )
    with pytest.raises(SystemExit):
        deploy.workspace_options(
            {"workspace": "ws_test"},
            environment="DEV",
            item_types=["Notebook"],
            fabric_dir=fabric_dir,
        )


def test_main_publishes_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``main`` builds the workspace and publishes every in-scope item.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}
    published: list[object] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            """Initialize the test double.

            Args:
                **kwargs: Value passed as ``kwargs``.
            """
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_test"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)

    assert deploy.main([]) == 0
    assert captured["workspace_name"] == "ws_test"
    assert captured["token_credential"] == "cred"
    assert captured["item_type_in_scope"] == ["Notebook"]
    assert len(published) == 1


def test_main_publishes_analytics_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``--profile analytics`` deploys from ``fabric/analytics``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}
    published: list[object] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            """Initialize the test double.

            Args:
                **kwargs: Value passed as ``kwargs``.
            """
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "analytics"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_analytics_dev"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)

    assert deploy.main(["--profile", "analytics"]) == 0
    assert captured["workspace_name"] == "ws_analytics_dev"
    assert Path(str(captured["repository_directory"])) == fabric_dir
    assert len(published) == 1


def test_workspace_options_analytics_requires_parameter_file(
    tmp_path: Path,
) -> None:
    """The analytics profile root still requires its generated parameter file.

    Args:
        tmp_path: Temporary directory fixture.
    """
    analytics: Path = tmp_path / "fabric" / "analytics"
    analytics.mkdir(parents=True)
    with pytest.raises(SystemExit):
        deploy.workspace_options(
            {"workspace": "ws_analytics_dev"},
            environment="DEV",
            item_types=["Notebook"],
            fabric_dir=analytics,
        )


def test_wheel_distribution_name_normalizes_underscores() -> None:
    """The wheel prefix maps to a PEP 503 distribution name."""
    wheel: Path = Path("end_to_end_fabric_ml-0.1.0-py3-none-any.whl")
    assert deploy.wheel_distribution_name(wheel) == "end-to-end-fabric-ml"


def test_build_project_wheel_returns_the_newest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``uv build`` is invoked in the repository and the newest wheel is returned.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """

    def fake_run(command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        """Return a fake value for the test.

        Args:
            command: Value passed as ``command``.
            **_: Value passed as ``_``.

        Returns:
            Result of ``fake_run``.
        """
        (tmp_path / "fabric_forecast-0.1.0-py3-none-any.whl").write_bytes(b"new")
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(deploy.shutil, "which", lambda _: "uv")
    monkeypatch.setattr(deploy.subprocess, "run", fake_run)

    wheel: Path = deploy.build_project_wheel(tmp_path)
    assert wheel.name == "fabric_forecast-0.1.0-py3-none-any.whl"


def test_build_project_wheel_fails_without_uv(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing uv is an explicit error, not a silent empty Environment.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    with pytest.raises(SystemExit):
        deploy.build_project_wheel()


def test_stage_environment_wheels_replaces_same_distribution(tmp_path: Path) -> None:
    """Staging removes old versions of the same distribution and keeps others.

    Args:
        tmp_path: Temporary directory fixture.
    """
    profile: Path = tmp_path / "fabric" / "analytics"
    libraries: Path = (
        profile / "ml" / "Forecast_Environment.Environment" / "Libraries" / "CustomLibraries"
    )
    libraries.mkdir(parents=True)
    old: Path = libraries / "end_to_end_fabric_ml-0.1.0-py3-none-any.whl"
    old.write_bytes(b"old")
    other: Path = libraries / "other_package-1.0.0-py3-none-any.whl"
    other.write_bytes(b"other")
    wheel: Path = tmp_path / "end_to_end_fabric_ml-0.2.0-py3-none-any.whl"
    wheel.write_bytes(b"new")

    staged: list[Path] = deploy.stage_environment_wheels(profile, wheel)

    assert staged == [libraries / wheel.name]
    assert not old.exists()
    assert other.exists()
    assert (libraries / wheel.name).read_bytes() == b"new"


def test_main_stages_the_wheel_for_the_environment_type(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--types Environment`` builds and stages the wheel before publishing.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}
    was_staged: list[Path] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            """Initialize the test double.

            Args:
                **kwargs: Value passed as ``kwargs``.
            """
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "analytics"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "ml" / "Forecast_Environment.Environment").mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    wheel: Path = tmp_path / "end_to_end_fabric_ml-0.1.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_analytics_dev"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", lambda _: None)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)
    monkeypatch.setattr(deploy, "build_project_wheel", lambda: wheel)

    def fake_stage(_root: Path, staged_wheel: Path) -> list[Path]:
        """Record the wheel passed to the staging step.

        Args:
            _root: Path for ``_root``.
            staged_wheel: Path for ``staged_wheel``.

        Returns:
            Result of ``fake_stage``.
        """
        was_staged.append(staged_wheel)
        return []

    monkeypatch.setattr(deploy, "stage_environment_wheels", fake_stage)

    assert deploy.main(["--profile", "analytics", "--types", "Environment"]) == 0
    assert captured["item_type_in_scope"] == ["Environment"]
    assert was_staged == [wheel]


def test_main_stages_the_wheel_for_the_dataplatform_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--profile dataplatform --types Environment`` stages the dataplatform wheel.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}
    was_staged: list[Path] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            """Initialize the test double.

            Args:
                **kwargs: Value passed as ``kwargs``.
            """
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "ops" / "Dataplatform_Environment.Environment").mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    wheel: Path = tmp_path / "end_to_end_fabric_ml-0.1.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_dataplatform_dev"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", lambda _: None)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)
    monkeypatch.setattr(deploy, "build_project_wheel", lambda: wheel)

    def fake_stage(_root: Path, staged_wheel: Path) -> list[Path]:
        """Record the wheel passed to the staging step.

        Args:
            _root: Path for ``_root``.
            staged_wheel: Path for ``staged_wheel``.

        Returns:
            Result of ``fake_stage``.
        """
        was_staged.append(staged_wheel)
        return []

    monkeypatch.setattr(deploy, "stage_environment_wheels", fake_stage)

    assert deploy.main(["--profile", "dataplatform", "--types", "Environment"]) == 0
    assert captured["workspace_name"] == "ws_dataplatform_dev"
    assert captured["item_type_in_scope"] == ["Environment"]
    assert was_staged == [wheel]


def test_main_rejects_environment_type_without_environment_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--types Environment`` fails clearly when no Environment is staged.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    fabric_dir: Path = tmp_path / "fabric" / "analytics"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_analytics_dev"})
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)
    monkeypatch.setattr(deploy, "build_project_wheel", lambda: pytest.fail("wheel built"))
    with pytest.raises(SystemExit, match=r"no \*\.Environment"):
        deploy.main(["--profile", "analytics", "--types", "Environment"])


def test_environment_publish_logs_elapsed_time(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Environment publishing logs start and completion with elapsed seconds.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    captured: dict[str, Any] = {}

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            """Initialize the test double.

            Args:
                **kwargs: Value passed as ``kwargs``.
            """
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "analytics"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "ml" / "Forecast_Environment.Environment").mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    wheel: Path = tmp_path / "end_to_end_fabric_ml-0.1.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    times: list[float] = [100.0, 112.5]

    def monotonic() -> float:
        """Return the next simulated timestamp.

        Returns:
            The next timestamp from the test list.
        """
        return times.pop(0)

    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_analytics_dev"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", lambda _: None)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)
    monkeypatch.setattr(deploy, "build_project_wheel", lambda: wheel)
    monkeypatch.setattr(deploy, "stage_environment_wheels", lambda _root, _wheel: [wheel])
    monkeypatch.setattr(deploy.time, "monotonic", monotonic)

    assert deploy.main(["--profile", "analytics", "--types", "Environment"]) == 0
    output: str = capsys.readouterr().out
    assert "Environment publish started" in output
    assert "Environment publish completed in 12.5s" in output
    assert captured["item_type_in_scope"] == ["Environment"]
