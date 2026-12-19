# Fabric ops wrappers. Install `just` first: https://github.com/casey/just
#
# Portable across Linux/macOS (POSIX `sh`) and Windows (`pwsh`). Recipes keep
# shell-agnostic `uv run python ...` commands and `quote()` protects every
# recipe argument on both shells.
#
# Confirm a teardown with the `--` separator:
#   just destroy dataplatform ws_dataplatform_dev -- --yes
set shell := ["sh", "-cu"]
set windows-shell := ["pwsh", "-NoProfile", "-Command"]
set unstable
set lists

default:
    @just --list

bootstrap profile="dataplatform":
    uv run python scripts/bootstrap.py --profile {{quote(profile)}}

deploy profile="dataplatform" types="Notebook":
    uv run python scripts/deploy.py --profile {{quote(profile)}} --types {{quote(types)}}

status profile="analytics":
    uv run python scripts/status.py --profile {{quote(profile)}}

status-all:
    uv run python scripts/status.py --profile dataplatform
    uv run python scripts/status.py --profile analytics

upload-configs profile="dataplatform":
    uv run python scripts/upload_configs.py --profile {{quote(profile)}}

maintenance profile="dataplatform":
    uv run python scripts/maintenance.py --profile {{quote(profile)}}

destroy profile="dataplatform" workspace="" *extra:
    uv run python scripts/destroy.py --profile {{quote(profile)}} --workspace {{quote(workspace)}} {{quote(extra)}}

destroy-all *extra:
    uv run python scripts/destroy_all.py {{quote(extra)}}

versions:
    uv run python scripts/versions.py

test:
    uv run pytest

lint:
    uv run ruff check .
    uv run python scripts/check_conventions.py
    uv run mypy scripts src tests
