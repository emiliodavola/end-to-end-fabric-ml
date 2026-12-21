"""Tests for the dashboard SQL/authentication readiness probe."""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

ROOT: Path = Path(__file__).resolve().parents[1]
APP_DIR: Path = ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import readiness  # noqa: E402
import streamlit_app  # noqa: E402


def _failing_engine(message: str) -> Any:
    """Return a fake engine whose connection attempt raises ``message``.

    Args:
        message: Exception text raised when ``connect()`` is called.

    Returns:
        A minimal engine-like object.
    """

    def connect() -> Any:
        """Raise the configured connection error.

        Returns:
            Result of ``connect``.
        """
        raise RuntimeError(message)

    return SimpleNamespace(connect=connect)


def test_readiness_probe_reports_ready_on_a_working_connection() -> None:
    """A successful SELECT 1 reports ready with the sanitized structured line."""
    from sqlalchemy import create_engine

    engine: Any = create_engine("sqlite://")
    result: Any = streamlit_app.readiness_probe(engine=engine, timeout_seconds=5)
    assert result.ready is True
    assert result.status == "ready"
    assert result.category == "ok"
    assert result.reference is None
    assert result.log_line() == (
        "dashboard readiness status=ready category=ok timeout_seconds=5 reference=-"
    )


def test_readiness_probe_reports_missing_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing FABRIC_SQL_* variables are reported as configuration failures.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.delenv("FABRIC_SQL_SERVER", raising=False)
    monkeypatch.delenv("FABRIC_SQL_DATABASE", raising=False)
    result: Any = streamlit_app.readiness_probe(timeout_seconds=4)
    assert result.ready is False
    assert result.status == "not_ready"
    assert result.category == "configuration"
    assert result.reference is not None
    assert "status=not_ready category=configuration timeout_seconds=4" in result.log_line()


@pytest.mark.parametrize(
    ("message", "expected_category"),
    [
        ("Login failed: AADSTS7000215 SECRET-CLIENT-SECRET", "authentication"),
        ("Unable to connect: server not found SECRET-HOST", "endpoint"),
        ("connection timed out after 10s SECRET-HOST", "endpoint"),
        ("unexpected driver failure SECRET-DETAIL", "unknown"),
    ],
)
def test_readiness_probe_classifies_failures_without_leaking_details(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    message: str,
    expected_category: str,
) -> None:
    """Failure categories are distinguishable and secrets stay out of logs.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        caplog: Pytest log capture fixture.
        message: Error message.
        expected_category: Value passed as ``expected_category``.
    """
    caplog.set_level(logging.ERROR, logger="fabric_forecast.dashboard")
    result: Any = streamlit_app.readiness_probe(engine=_failing_engine(message), timeout_seconds=6)
    assert result.ready is False
    assert result.status == "not_ready"
    assert result.category == expected_category
    assert result.reference is not None
    line: str = result.log_line()
    assert f"status=not_ready category={expected_category} timeout_seconds=6" in line
    assert result.reference in line
    assert "SECRET-" not in line
    assert "SECRET-" not in caplog.text
    assert result.reference in caplog.text


def test_readiness_probe_rejects_non_positive_timeout() -> None:
    """The probe timeout must be a positive number of seconds."""
    with pytest.raises(ValueError):
        streamlit_app.readiness_probe(timeout_seconds=0)


def test_connection_creator_forwards_the_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """The bounded probe timeout reaches the pyodbc connection opener.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}

    def fake_open(
        connection_string: str, token: str, *, timeout_seconds: int | None = None
    ) -> object:
        """Record the arguments passed to the connection opener.

        Args:
            connection_string: Value passed as ``connection_string``.
            token: Value passed as ``token``.
            timeout_seconds: Value passed as ``timeout_seconds``.

        Returns:
            Result of ``fake_open``.
        """
        captured["connection_string"] = connection_string
        captured["token"] = token
        captured["timeout_seconds"] = timeout_seconds
        return object()

    monkeypatch.setattr(streamlit_app, "_open_connection", fake_open)
    credential: Any = SimpleNamespace(get_token=lambda scope: SimpleNamespace(token="token-1"))
    creator: Any = streamlit_app._connection_creator("DRIVER=test", credential, timeout_seconds=7)
    creator()
    assert captured == {
        "connection_string": "DRIVER=test",
        "token": "token-1",
        "timeout_seconds": 7,
    }


def test_readiness_engine_uses_configured_endpoint_and_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The dedicated probe engine receives the env endpoint and timeout.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}

    def fake_build(
        server: str,
        database: str,
        *,
        credential: Any | None = None,
        timeout_seconds: int | None = None,
    ) -> Any:
        """Record the engine build arguments and return a disposable stub.

        Args:
            server: Value passed as ``server``.
            database: Value passed as ``database``.
            credential: Value passed as ``credential``.
            timeout_seconds: Value passed as ``timeout_seconds``.

        Returns:
            Result of ``fake_build``.
        """
        captured.update(
            {
                "server": server,
                "database": database,
                "credential": credential,
                "timeout_seconds": timeout_seconds,
            }
        )
        return SimpleNamespace(dispose=lambda: None)

    monkeypatch.setenv("FABRIC_SQL_SERVER", "example.fabric.microsoft.com")
    monkeypatch.setenv("FABRIC_SQL_DATABASE", "lh_analytics")
    monkeypatch.setattr(streamlit_app, "_build_engine", fake_build)
    streamlit_app._readiness_engine(5)
    assert captured == {
        "server": "example.fabric.microsoft.com",
        "database": "lh_analytics",
        "credential": None,
        "timeout_seconds": 5,
    }


def test_readiness_cli_emits_ready_line_and_exit_code(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The CLI prints the structured line and exits 0 when ready.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """

    def fake_probe(*, timeout_seconds: int = 10) -> streamlit_app.ReadinessResult:
        """Return a ready result with the requested timeout.

        Args:
            timeout_seconds: Timeout passed to the probe.

        Returns:
            A ready result.
        """
        return streamlit_app.ReadinessResult(
            status="ready", category="ok", timeout_seconds=timeout_seconds, reference=None
        )

    monkeypatch.delenv("RENDER_GIT_COMMIT", raising=False)
    monkeypatch.setattr(readiness.streamlit_app, "readiness_probe", fake_probe)
    exit_code: int = readiness.main(["--timeout", "7"])
    captured: Any = capsys.readouterr()
    assert exit_code == 0
    assert captured.out.strip() == (
        "dashboard readiness status=ready category=ok timeout_seconds=7 reference=-"
    )


def test_readiness_cli_appends_render_commit_when_available(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Render's commit SHA is appended so a deploy check cannot match stale logs.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    commit: str = "0123456789abcdef0123456789abcdef01234567"

    def fake_probe(*, timeout_seconds: int = 10) -> streamlit_app.ReadinessResult:
        """Return a ready result with the requested timeout.

        Args:
            timeout_seconds: Timeout passed to the probe.

        Returns:
            A ready result.
        """
        return streamlit_app.ReadinessResult(
            status="ready", category="ok", timeout_seconds=timeout_seconds, reference=None
        )

    monkeypatch.setenv("RENDER_GIT_COMMIT", commit)
    monkeypatch.setattr(readiness.streamlit_app, "readiness_probe", fake_probe)
    exit_code: int = readiness.main(["--timeout", "7"])
    captured: Any = capsys.readouterr()
    assert exit_code == 0
    assert captured.out.strip() == (
        "dashboard readiness status=ready category=ok timeout_seconds=7 reference=- "
        f"commit={commit}"
    )


def test_readiness_cli_exits_non_zero_when_not_ready(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The CLI prints the failure line and exits 1 when readiness fails.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """

    def fake_probe(*, timeout_seconds: int = 10) -> streamlit_app.ReadinessResult:
        """Return an authentication failure result.

        Args:
            timeout_seconds: Timeout passed to the probe.

        Returns:
            A not-ready authentication result.
        """
        return streamlit_app.ReadinessResult(
            status="not_ready",
            category="authentication",
            timeout_seconds=timeout_seconds,
            reference="abc123def456",
        )

    monkeypatch.delenv("RENDER_GIT_COMMIT", raising=False)
    monkeypatch.setattr(readiness.streamlit_app, "readiness_probe", fake_probe)
    exit_code: int = readiness.main(["--timeout", "3"])
    captured: Any = capsys.readouterr()
    assert exit_code == 1
    assert captured.out.strip() == (
        "dashboard readiness status=not_ready category=authentication "
        "timeout_seconds=3 reference=abc123def456"
    )
