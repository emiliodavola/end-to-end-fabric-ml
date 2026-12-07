"""Tests for the hourly serving schedule payload."""

from __future__ import annotations

import schedule_forecast


def test_schedule_payload_uses_new_york_timezone() -> None:
    """The schedule asks Fabric for Eastern Standard Time, not a fixed offset."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", "2027-01-25T00:00:00", 60, "Eastern Standard Time"
    )
    configuration = payload["configuration"]
    assert payload["enabled"] is True
    assert configuration["localTimeZoneId"] == "Eastern Standard Time"
    assert configuration["type"] == "Cron"
    assert configuration["interval"] == 60


def test_schedule_command_targets_the_serving_notebook() -> None:
    """The command targets the analytics serving notebook."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", "2027-01-25T00:00:00", 60, "Eastern Standard Time"
    )
    command = schedule_forecast.command("ws_analytics_dev", payload)
    assert command[:3] == ["fab", "job", "run-sch"]
    assert command[3] == "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook"
    assert command[4] == "--input"
