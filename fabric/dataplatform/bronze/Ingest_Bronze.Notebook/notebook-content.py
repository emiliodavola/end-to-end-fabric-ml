# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Generalised bronze ingester: manifest + config driven, resumable.
import json
import os

from fabric_forecast.ingest import (
    IngestSettings,
    ManifestSelection,
    load_manifest,
    parse_ingest_config,
    select_manifest,
)
from fabric_forecast.ingest_spark import run_bronze_ingest
from fabric_forecast.validation import validate_reset_table

MANIFEST_PATH: str = "/lakehouse/default/Files/_config/manifest.csv"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/ingest.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
LANDING_DIR: str = "/lakehouse/default/Files/_landing"
RESULT_DIR: str = "/lakehouse/default/Files/_ingest_log"
LOG_TABLE: str = "bronze_ingest_log"

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(LANDING_DIR, exist_ok=True)
os.makedirs(RESULT_DIR, exist_ok=True)

with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, object] = json.load(config_handle)

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_bronze/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, object] = json.load(window_handle)

settings: IngestSettings = parse_ingest_config(config)
reset_tables: list[str] = [
    validate_reset_table(str(name)) for name in config.get("reset_tables", [])
]
for table_name in reset_tables:
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")

selection: ManifestSelection = select_manifest(
    load_manifest(MANIFEST_PATH), window, settings.services
)
if selection.missing_pairs or selection.not_present:
    raise RuntimeError(
        "manifest coverage is incomplete: "
        f"missing={selection.missing_pairs[:10]} not_present={selection.not_present[:10]}"
    )

summary: dict[str, object] = run_bronze_ingest(
    spark,
    manifest=selection.manifest,
    config=config,
    max_cast_null_drift=settings.max_cast_null_drift,
    keep_landing=settings.keep_landing,
    landing_dir=LANDING_DIR,
    result_dir=RESULT_DIR,
    log_table=LOG_TABLE,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
