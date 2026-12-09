"""Tests for the hourly serving schedule payload."""

from __future__ import annotations

from datetime import datetime

import schedule_forecast


def test_default_end_is_not_after_the_freeze() -> None:
    """The default schedule ends before the 2027-01-20 D26 freeze."""
    end: datetime = datetime.fromisoformat(schedule_forecast.DEFAULT_END)
    freeze: datetime = datetime.fromisoformat(schedule_forecast.FREEZE_AT)
    assert end < freeze


def test_schedule_payload_uses_new_york_timezone() -> None:
    """The schedule asks Fabric for Eastern Standard Time, not a fixed offset."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    configuration = payload["configuration"]
    assert payload["enabled"] is True
    assert configuration["localTimeZoneId"] == "Eastern Standard Time"
    assert configuration["type"] == "Cron"
    assert configuration["interval"] == 60


def test_schedule_command_targets_the_serving_notebook() -> None:
    """The command targets the analytics serving notebook."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    command = schedule_forecast.command("ws_analytics_dev", payload)
    assert command[:3] == ["fab", "job", "run-sch"]
    assert command[3] == "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook"
    assert command[4] == "--input"


def test_schedule_command_can_target_the_monitor_notebook() -> None:
    """The monitor is scheduled with the same payload and a different item."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    command = schedule_forecast.command(
        "ws_analytics_dev", payload, schedule_forecast.ITEM_PATHS["monitor"]
    )
    assert command[3] == "ws_analytics_dev.Workspace/ml.Folder/Monitor_Forecast.Notebook"


def test_schedule_command_can_target_the_replay_notebook() -> None:
    """The dataplatform replay can be scheduled with the same payload."""
    payload = schedule_forecast.schedule_payload(
        "2026-12-09T00:00:00", "2026-12-13T00:00:00", 30, "Eastern Standard Time"
    )
    command = schedule_forecast.command(
        "ws_dataplatform_dev", payload, schedule_forecast.ITEM_PATHS["replay"]
    )
    assert command[3] == "ws_dataplatform_dev.Workspace/ops.Folder/Replay_August.Notebook"
    assert '"interval": 30' in command[5]
