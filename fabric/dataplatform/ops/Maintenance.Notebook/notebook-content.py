# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

TABLES: str = (
    "ws_dataplatform_dev.lh_silver.dbo.silver_trips,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock"
)
RETENTION_HOURS: int = 168
RUN_VACUUM: bool = True
DRY_RUN: bool = False

# CELL ********************

# Delta maintenance: OPTIMIZE and explicit-retention VACUUM for silver/gold/replay tables.
import json
import os
import re
from datetime import datetime, timezone
from typing import Any

TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)
RESULT_DIR: str = "/lakehouse/default/Files/_maintenance_log"
os.makedirs(RESULT_DIR, exist_ok=True)


def validate_table_name(value: str) -> str:
    """Validate a plain or schema-qualified Delta table name.

    Args:
        value: Candidate table name.

    Returns:
        The trimmed table name.

    Raises:
        ValueError: If the name contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_NAME_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table name: {value!r}")
    return text


def parse_tables(value: str) -> list[str]:
    """Split and validate the maintenance table list.

    Args:
        value: Comma-separated table names.

    Returns:
        Ordered unique table names.
    """
    names: list[str] = []
    for part in str(value).split(","):
        name: str = part.strip()
        if not name:
            continue
        validated: str = validate_table_name(name)
        if validated not in names:
            names.append(validated)
    if not names:
        raise ValueError("at least one maintenance table is required")
    return names


retention_hours: int = int(RETENTION_HOURS)
if retention_hours < 168:
    raise ValueError(f"RETENTION_HOURS must be >= 168, got {retention_hours}")
tables: list[str] = parse_tables(TABLES)
summary: dict[str, Any] = {
    "started_at": datetime.now(timezone.utc).isoformat(),
    "retention_hours": retention_hours,
    "run_vacuum": bool(RUN_VACUUM),
    "dry_run": bool(DRY_RUN),
    "tables": [],
}
for table_name in tables:
    detail: Any = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    before: dict[str, int] = {
        "numFiles": int(detail["numFiles"] or 0),
        "sizeInBytes": int(detail["sizeInBytes"] or 0),
    }
    optimize_statement: str = f"OPTIMIZE {table_name}"
    vacuum_statement: str = f"VACUUM {table_name} RETAIN {retention_hours} HOURS"
    statements: list[str] = [optimize_statement]
    if bool(RUN_VACUUM):
        statements.append(vacuum_statement)
    if not bool(DRY_RUN):
        spark.sql(optimize_statement)
        if bool(RUN_VACUUM):
            spark.sql(vacuum_statement)
    after_detail: Any = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    after: dict[str, int] = {
        "numFiles": int(after_detail["numFiles"] or 0),
        "sizeInBytes": int(after_detail["sizeInBytes"] or 0),
    }
    summary["tables"].append(
        {
            "table": table_name,
            "statements": statements,
            "before": before,
            "after": after,
        }
    )
    print(json.dumps(summary["tables"][-1], default=str))
summary["finished_at"] = datetime.now(timezone.utc).isoformat()
with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
    json.dump(summary, handle, indent=2, default=str)
print(json.dumps(summary, indent=2, default=str))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
