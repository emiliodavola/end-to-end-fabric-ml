"""Tests for atomic runtime JSON artifacts and validated artifact loads."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from fabric_forecast import atomic_io, gold_common, orchestration, replay_month, replay_prepare


def test_atomic_write_json_replaces_file_and_preserves_non_ascii(tmp_path: Path) -> None:
    """Atomic JSON writes replace the target and keep UTF-8 characters literal.

    Args:
        tmp_path: Temporary directory holding the artifact.
    """
    target: Path = tmp_path / "artifact.json"
    target.write_text("old", encoding="utf-8")
    payload: dict[str, object] = {"status": "ok", "name": "München"}
    atomic_io.atomic_write_json(target, payload)
    text: str = target.read_text(encoding="utf-8")
    assert text == json.dumps(payload, indent=2, ensure_ascii=False)
    assert json.loads(text) == payload
    assert [item.name for item in tmp_path.iterdir()] == ["artifact.json"]


def test_atomic_write_json_replace_failure_keeps_old_file_and_removes_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed atomic replace leaves the old file and no temporary sibling.

    Args:
        tmp_path: Temporary directory holding the artifact.
        monkeypatch: Pytest monkeypatch fixture.
    """
    target: Path = tmp_path / "artifact.json"
    old_text: str = '{"status": "old"}'
    target.write_text(old_text, encoding="utf-8")

    def failing_replace(source: object, destination: object) -> None:
        """Raise the configured replace failure.

        Args:
            source: Source path passed to ``os.replace``.
            destination: Destination path passed to ``os.replace``.
        """
        raise OSError("replace failed")

    monkeypatch.setattr(atomic_io.os, "replace", failing_replace)
    with pytest.raises(OSError, match="replace failed"):
        atomic_io.atomic_write_json(target, {"status": "new"})
    assert target.read_text(encoding="utf-8") == old_text
    assert [item.name for item in tmp_path.iterdir()] == ["artifact.json"]


def test_load_json_object_validates_shape_and_classifies_errors(tmp_path: Path) -> None:
    """The shared loader accepts objects and classifies corrupt or wrong shapes.

    Args:
        tmp_path: Temporary directory holding test artifacts.
    """
    valid: Path = tmp_path / "valid.json"
    payload: dict[str, object] = {"status": "ok", "name": "München"}
    atomic_io.atomic_write_json(valid, payload)
    assert atomic_io.load_json_object(valid) == payload

    corrupt: Path = tmp_path / "corrupt.json"
    corrupt.write_text('{"status":', encoding="utf-8")
    with pytest.raises(atomic_io.JsonArtifactError) as corrupt_error:
        atomic_io.load_json_object(corrupt)
    assert corrupt_error.value.kind == "corrupt"
    assert str(corrupt) in str(corrupt_error.value)
    assert not isinstance(corrupt_error.value, json.JSONDecodeError)

    wrong: Path = tmp_path / "wrong.json"
    wrong.write_text("[1, 2]", encoding="utf-8")
    with pytest.raises(atomic_io.JsonArtifactError) as wrong_error:
        atomic_io.load_json_object(wrong)
    assert wrong_error.value.kind == "shape"
    assert "object" in str(wrong_error.value)

    bad_bytes: Path = tmp_path / "bad_bytes.json"
    bad_bytes.write_bytes(b"\xff\xfe\x00")
    with pytest.raises(atomic_io.JsonArtifactError) as bytes_error:
        atomic_io.load_json_object(bad_bytes)
    assert bytes_error.value.kind == "corrupt"

    missing_key: Path = tmp_path / "missing_key.json"
    missing_key.write_text('{"a": 1}', encoding="utf-8")
    with pytest.raises(atomic_io.JsonArtifactError) as key_error:
        atomic_io.load_json_object(missing_key, required_keys=("a", "b"))
    assert key_error.value.kind == "shape"
    assert "missing required keys: b" in str(key_error.value)


def test_parse_json_object_labels_the_source_and_required_keys() -> None:
    """Text parsing uses the supplied source label and enforces required keys."""
    parsed: dict[str, Any] = atomic_io.parse_json_object('{"status": "ok"}', source="inline")
    assert parsed == {"status": "ok"}
    with pytest.raises(atomic_io.JsonArtifactError) as corrupt:
        atomic_io.parse_json_object("{", source="inline")
    assert "inline" in str(corrupt.value)
    assert corrupt.value.kind == "corrupt"
    with pytest.raises(atomic_io.JsonArtifactError) as shape:
        atomic_io.parse_json_object("[]", source="inline")
    assert shape.value.kind == "shape"


def test_load_json_object_raises_file_not_found_for_missing_file(tmp_path: Path) -> None:
    """Missing artifacts raise FileNotFoundError so callers can handle absence.

    Args:
        tmp_path: Temporary directory holding test artifacts.
    """
    with pytest.raises(FileNotFoundError):
        atomic_io.load_json_object(tmp_path / "missing.json")


def test_runtime_modules_route_json_io_through_shared_helpers() -> None:
    """Every cited runtime module uses the shared atomic writer and validated loads."""
    root: Path = Path(__file__).resolve().parents[1]
    writers: tuple[str, ...] = (
        "orchestration.py",
        "replay_month.py",
        "ingest_spark.py",
        "silver_spark.py",
        "maintenance_spark.py",
        "replay_prepare.py",
        "replay_validate.py",
        "gold_common.py",
    )
    for module_name in writers:
        source: str = (root / "src" / "fabric_forecast" / module_name).read_text(encoding="utf-8")
        assert "atomic_write_json" in source, module_name
        assert "json.dump(" not in source, module_name
    status_source: str = (root / "scripts" / "status.py").read_text(encoding="utf-8")
    assert "parse_json_object" in status_source
    assert "json.loads(" not in status_source
    for module_name in ("orchestration.py", "replay_prepare.py", "gold_common.py"):
        source = (root / "src" / "fabric_forecast" / module_name).read_text(encoding="utf-8")
        assert "load_json_object" in source, module_name


def _circular_payload(status: str) -> dict[str, Any]:
    """Build a payload whose circular reference fails JSON serialisation.

    Args:
        status: Value stored under ``status``.

    Returns:
        A dict whose ``self`` key references the dict itself.
    """
    payload: dict[str, Any] = {"status": status}
    payload["self"] = payload
    return payload


def _assert_old_file_survives_failed_write(
    tmp_path: Path,
    target_name: str,
    write: Any,
) -> None:
    """Assert a failed serialisation leaves the target JSON untouched.

    Args:
        tmp_path: Temporary directory holding the target file.
        target_name: File name inside ``tmp_path``.
        write: Callable receiving the circular payload.
    """
    target: Path = tmp_path / target_name
    old_text: str = '{"status": "old"}'
    target.write_text(old_text, encoding="utf-8")
    with pytest.raises(ValueError):
        write(_circular_payload("new"))
    assert target.read_text(encoding="utf-8") == old_text
    assert [item.name for item in tmp_path.iterdir()] == [target_name]


def test_write_summary_json_keeps_existing_file_on_mid_write_failure(tmp_path: Path) -> None:
    """A failed summary write does not truncate the previous summary.

    Args:
        tmp_path: Temporary directory holding the summary.
    """
    path: Path = tmp_path / "summary.json"
    _assert_old_file_survives_failed_write(
        tmp_path,
        "summary.json",
        lambda payload: orchestration.write_summary_json(str(path), payload),
    )


def test_gold_common_write_json_keeps_existing_file_on_mid_write_failure(
    tmp_path: Path,
) -> None:
    """A failed gold-layer JSON write does not truncate the previous file.

    Args:
        tmp_path: Temporary directory holding the JSON target.
    """
    path: Path = tmp_path / "summary.json"
    _assert_old_file_survives_failed_write(
        tmp_path,
        "summary.json",
        lambda payload: gold_common.write_json(str(path), payload),
    )


def test_replay_month_summary_write_keeps_existing_file_on_mid_write_failure(
    tmp_path: Path,
) -> None:
    """A failed replay summary write does not truncate the previous summary.

    Args:
        tmp_path: Temporary directory holding the replay result files.
    """
    _assert_old_file_survives_failed_write(
        tmp_path,
        "summary.json",
        lambda payload: replay_month.write_summary(payload, result_dir=str(tmp_path)),
    )


def test_replay_prepare_summary_write_keeps_existing_file_on_mid_write_failure(
    tmp_path: Path,
) -> None:
    """A failed preparation summary write does not truncate the previous file.

    Args:
        tmp_path: Temporary directory holding the preparation result files.
    """
    _assert_old_file_survives_failed_write(
        tmp_path,
        "prepare_summary_2026-08.json",
        lambda payload: replay_prepare.write_prepare_summary(payload, str(tmp_path), "2026-08"),
    )


def test_load_summary_json_classifies_corrupt_json(tmp_path: Path) -> None:
    """A truncated summary raises a classified error, not JSONDecodeError.

    Args:
        tmp_path: Temporary directory holding the corrupt summary.
    """
    path: Path = tmp_path / "summary.json"
    path.write_text('{"status": "ok"', encoding="utf-8")
    with pytest.raises(ValueError) as excinfo:
        orchestration.load_summary_json(str(path))
    error: BaseException = excinfo.value
    assert not isinstance(error, json.JSONDecodeError)
    assert type(error).__name__ == "JsonArtifactError"
    assert "corrupt" in str(error)
    assert str(path) in str(error)


def test_load_summary_json_rejects_non_object_shape(tmp_path: Path) -> None:
    """A non-object summary is rejected with a classified shape error.

    Args:
        tmp_path: Temporary directory holding the malformed summary.
    """
    path: Path = tmp_path / "summary.json"
    path.write_text("[1, 2]", encoding="utf-8")
    with pytest.raises(ValueError) as excinfo:
        orchestration.load_summary_json(str(path))
    error: BaseException = excinfo.value
    assert type(error).__name__ == "JsonArtifactError"
    assert "shape" in str(error)


def test_gold_common_loaders_classify_corrupt_and_wrong_shape(tmp_path: Path) -> None:
    """Gold config loading reports classified corrupt and wrong-shape errors.

    Args:
        tmp_path: Temporary directory holding the config file.
    """
    config_path: Path = tmp_path / "gold.json"
    config_path.write_text("{not json", encoding="utf-8")
    with pytest.raises(ValueError) as corrupt:
        gold_common.load_gold_config(str(config_path))
    assert not isinstance(corrupt.value, json.JSONDecodeError)
    assert type(corrupt.value).__name__ == "JsonArtifactError"
    config_path.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError) as shape:
        gold_common.load_gold_config(str(config_path))
    assert type(shape.value).__name__ == "JsonArtifactError"


def test_summary_helpers_keep_missing_and_roundtrip_behavior(tmp_path: Path) -> None:
    """Existing summary behavior is unchanged: missing is empty and roundtrip works.

    Args:
        tmp_path: Temporary directory holding the summary.
    """
    path: str = str(tmp_path / "summary.json")
    assert orchestration.load_summary_json(path) == {}
    payload: dict[str, Any] = {"status": "ok", "value": 3}
    orchestration.write_summary_json(path, payload)
    assert orchestration.load_summary_json(path) == payload


def test_write_summary_manual_slice_files_still_written(tmp_path: Path) -> None:
    """Manual replay summaries still write summary.json and the slice file.

    Args:
        tmp_path: Temporary directory holding the result files.
    """
    summary: dict[str, Any] = {
        "status": "ok",
        "mode": "manual",
        "service": "yellow",
        "slice_label": "2026-08-01T0000",
    }
    replay_month.write_summary(summary, result_dir=str(tmp_path))
    assert json.loads((tmp_path / "summary.json").read_text(encoding="utf-8")) == summary
    assert (
        json.loads((tmp_path / "slice_yellow_2026-08-01T0000.json").read_text(encoding="utf-8"))
        == summary
    )
