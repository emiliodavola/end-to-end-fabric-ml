"""Tests for the optional dashboard access control gate."""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT: Path = Path(__file__).resolve().parents[1]
APP_DIR: Path = ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import access_control  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

_USERNAME: str = "dashboard-admin"
_PASSWORD: str = "correct horse battery staple"


def _app_script() -> str:
    """Return an offline AppTest script running the real dashboard entrypoint.

    Returns:
        The script source.
    """
    return f"""
import sys
sys.path.insert(0, {str(APP_DIR)!r})
import streamlit_app as app


def empty_origins():
    return []


app.load_origins = empty_origins
app.main()
"""


def _run_app() -> AppTest:
    """Run the dashboard AppTest with an empty origin list.

    Returns:
        The executed AppTest instance.
    """
    return AppTest.from_string(_app_script()).run(timeout=10)


def _stored_hash() -> str:
    """Return a fast test PBKDF2 hash for the fixture password.

    Returns:
        A ``pbkdf2_sha256`` hash string.
    """
    return access_control.hash_password(_PASSWORD, iterations=1000)


def test_hash_password_roundtrip_and_unique_salt() -> None:
    """Hashing uses PBKDF2 with a fresh salt and verifies the password."""
    first: str = access_control.hash_password(_PASSWORD, iterations=1000)
    second: str = access_control.hash_password(_PASSWORD, iterations=1000)
    assert first != second
    assert first.startswith("pbkdf2_sha256$1000$")
    assert access_control.verify_password(_PASSWORD, first) is True
    assert access_control.verify_password("wrong password", first) is False
    assert access_control.verify_password(_PASSWORD, "not-a-valid-hash") is False
    assert access_control.verify_password("", first) is False
    with pytest.raises(ValueError):
        access_control.hash_password("", iterations=1000)


def test_load_access_config_disabled_partial_malformed_and_configured() -> None:
    """Unset disables auth; partial/malformed fails closed; both set works."""
    disabled: access_control.AccessConfig = access_control.load_access_config({})
    assert disabled.auth_required is False
    assert disabled.error is None

    blank: access_control.AccessConfig = access_control.load_access_config(
        {"DASHBOARD_USERNAME": "  ", "DASHBOARD_PASSWORD_HASH": " "}
    )
    assert blank.auth_required is False
    assert blank.error is None

    partial: access_control.AccessConfig = access_control.load_access_config(
        {"DASHBOARD_USERNAME": _USERNAME}
    )
    assert partial.auth_required is True
    assert partial.error is not None
    assert "DASHBOARD_PASSWORD_HASH" in partial.error

    malformed: access_control.AccessConfig = access_control.load_access_config(
        {"DASHBOARD_USERNAME": _USERNAME, "DASHBOARD_PASSWORD_HASH": "plaintext"}
    )
    assert malformed.auth_required is True
    assert malformed.error is not None
    assert "pbkdf2_sha256" in malformed.error
    assert "plaintext" not in malformed.error
    assert access_control.verify_credentials(_USERNAME, _PASSWORD, malformed) is False

    stored: str = _stored_hash()
    configured: access_control.AccessConfig = access_control.load_access_config(
        {"DASHBOARD_USERNAME": _USERNAME, "DASHBOARD_PASSWORD_HASH": stored}
    )
    assert configured.auth_required is True
    assert configured.error is None
    assert configured.username == _USERNAME
    assert access_control.verify_credentials(_USERNAME, _PASSWORD, configured) is True
    assert access_control.verify_credentials(_USERNAME, "wrong", configured) is False
    assert access_control.verify_credentials("other", _PASSWORD, configured) is False
    assert access_control.verify_credentials("", _PASSWORD, configured) is False


def test_hash_cli_prints_a_verifiable_hash(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The hash helper prompts for a password and prints a verifiable hash.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setattr("getpass.getpass", lambda prompt: _PASSWORD)
    exit_code: int = access_control.main(["--hash", "--iterations", "1000"])
    captured: Any = capsys.readouterr()
    output: str = captured.out.strip()
    assert exit_code == 0
    assert output.startswith("pbkdf2_sha256$1000$")
    assert access_control.verify_password(_PASSWORD, output) is True
    assert _PASSWORD not in output


def test_app_public_mode_logs_one_warning_and_keeps_current_behavior(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Unset auth env vars keep the public dashboard with one warning.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        caplog: Pytest log capture fixture.
    """
    monkeypatch.delenv("DASHBOARD_USERNAME", raising=False)
    monkeypatch.delenv("DASHBOARD_PASSWORD_HASH", raising=False)
    caplog.set_level(logging.WARNING, logger="fabric_forecast.dashboard")
    app_test: AppTest = _run_app()
    assert not app_test.exception
    assert not app_test.error
    assert [str(item.value) for item in app_test.warning] == [
        "No reconciled rows in gold_predictions."
    ]
    assert not app_test.text_input
    assert "Dashboard access control disabled" in caplog.text
    caplog.clear()
    app_test.run(timeout=10)
    assert "Dashboard access control disabled" not in caplog.text


def test_app_blocks_sql_and_views_until_authenticated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Configured credentials gate the dashboard before any loader runs.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setenv("DASHBOARD_USERNAME", _USERNAME)
    monkeypatch.setenv("DASHBOARD_PASSWORD_HASH", _stored_hash())
    app_test: AppTest = _run_app()
    assert not app_test.exception
    assert not app_test.error
    assert [widget.label for widget in app_test.text_input] == ["Username", "Password"]
    assert any(button.label == "Sign in" for button in app_test.button)
    assert not any("No reconciled rows" in str(item.value) for item in app_test.warning)

    app_test.text_input(key="login_username").set_value(_USERNAME)
    app_test.text_input(key="login_password").set_value("wrong password")
    next(button for button in app_test.button if button.label == "Sign in").click()
    app_test.run(timeout=10)
    assert not app_test.exception
    assert [str(item.value) for item in app_test.error] == ["Invalid username or password."]
    assert app_test.session_state.get("dashboard_authenticated") is not True
    assert not any("No reconciled rows" in str(item.value) for item in app_test.warning)

    app_test.text_input(key="login_username").set_value(_USERNAME)
    app_test.text_input(key="login_password").set_value(_PASSWORD)
    next(button for button in app_test.button if button.label == "Sign in").click()
    app_test.run(timeout=10)
    assert not app_test.exception
    assert not app_test.error
    assert app_test.session_state["dashboard_authenticated"] is True
    assert [str(item.value) for item in app_test.warning] == [
        "No reconciled rows in gold_predictions."
    ]


def test_app_fails_closed_on_partial_or_malformed_auth_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partial or malformed access-control configuration blocks the app.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setenv("DASHBOARD_USERNAME", _USERNAME)
    monkeypatch.delenv("DASHBOARD_PASSWORD_HASH", raising=False)
    partial: AppTest = _run_app()
    assert not partial.exception
    assert any(
        "both DASHBOARD_USERNAME and DASHBOARD_PASSWORD_HASH" in str(item.value)
        for item in partial.error
    )
    assert not partial.text_input
    assert not any("No reconciled rows" in str(item.value) for item in partial.warning)

    monkeypatch.setenv("DASHBOARD_PASSWORD_HASH", "plaintext-password")
    malformed: AppTest = _run_app()
    assert not malformed.exception
    assert any("pbkdf2_sha256" in str(item.value) for item in malformed.error)
    assert not malformed.text_input
    assert not any("plaintext-password" in str(item.value) for item in malformed.error)


def test_render_blueprint_declares_optional_access_control_secrets() -> None:
    """The Blueprint exposes both access-control variables with sync: false."""
    document: dict[str, Any] = yaml.safe_load((ROOT / "render.yaml").read_text(encoding="utf-8"))
    service: dict[str, Any] = document["services"][0]
    env_vars: dict[str, dict[str, Any]] = {str(item["key"]): item for item in service["envVars"]}
    for key in ("DASHBOARD_USERNAME", "DASHBOARD_PASSWORD_HASH"):
        assert env_vars[key]["sync"] is False
        assert "value" not in env_vars[key]


def test_render_docs_document_access_control_and_accepted_risk() -> None:
    """The Render guide documents the optional gate, public risk and rate limits."""
    guide: str = (ROOT / "docs" / "render-deployment.md").read_text(encoding="utf-8")
    assert "DASHBOARD_USERNAME" in guide
    assert "DASHBOARD_PASSWORD_HASH" in guide
    assert "app/access_control.py --hash" in guide
    assert "sync: false" in guide
    assert "rate limit" in guide.lower()
    assert "accepted risk" in guide.lower()
