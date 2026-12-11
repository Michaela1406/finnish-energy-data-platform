
"""
Create and initialize Delta metadata tables for ingestion tracking.

Tables:
    energy.metadata.ingestion_runs
    energy.metadata.ingestion_checkpoints
"""

from databricks import sql


CATALOG = "energy"
METADATA_SCHEMA = "metadata"

INGESTION_RUNS_TABLE = f"{CATALOG}.{METADATA_SCHEMA}.ingestion_runs"
INGESTION_CHECKPOINTS_TABLE = (
    f"{CATALOG}.{METADATA_SCHEMA}.ingestion_checkpoints"
)


CREATE_METADATA_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS energy.metadata
"""


CREATE_INGESTION_RUNS = f"""
CREATE TABLE IF NOT EXISTS {INGESTION_RUNS_TABLE} (
    run_id STRING NOT NULL,
    pipeline_name STRING NOT NULL,
    source STRING,
    dataset_id STRING NOT NULL,

    status STRING NOT NULL,

    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,

    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,

    raw_records_count BIGINT,
    bronze_records_inserted BIGINT,

    error_message STRING,
    retry_of_run_id STRING,

    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
USING DELTA
"""


CREATE_INGESTION_CHECKPOINTS = f"""
CREATE TABLE IF NOT EXISTS {INGESTION_CHECKPOINTS_TABLE} (
    pipeline_name STRING NOT NULL,
    dataset_id STRING NOT NULL,

    last_successful_window_start TIMESTAMP,
    last_successful_window_end TIMESTAMP,

    last_successful_run_id STRING,

    updated_at TIMESTAMP NOT NULL
)
USING DELTA
"""


def initialize_metadata_tables(connection):
    """
    Ensure that the metadata schema and Delta tables exist.

    Safe to execute repeatedly. Existing tables are not overwritten.
    """
    cursor = connection.cursor()

    try:
        cursor.execute(CREATE_METADATA_SCHEMA)
        cursor.execute(CREATE_INGESTION_RUNS)
        cursor.execute(CREATE_INGESTION_CHECKPOINTS)

        print("Metadata schema and tables initialized successfully.")

    finally:
        cursor.close()
