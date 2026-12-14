from datetime import datetime, timezone

from databricks import sql

CATALOG = "energy"
METADATA_SCHEMA = "metadata"

INGESTION_CHECKPOINTS_TABLE = (
    f"{CATALOG}.{METADATA_SCHEMA}.ingestion_checkpoints"
)

def get_checkpoint(
    connection,
    pipeline_name,
    dataset_id
):
    SELECT_CHECKPOINT = f"""
        SELECT last_successful_window_start, last_successful_window_end, last_successful_run_id
        FROM {INGESTION_CHECKPOINTS_TABLE}
        WHERE pipeline_name = %s AND dataset_id = %s
        ORDER BY last_successful_window_start DESC
        LIMIT 1
    """
    cursor = connection.cursor()
    cursor.execute(SELECT_CHECKPOINT, (pipeline_name, dataset_id))
    result = cursor.fetchone()
    if result:
        return {
            "last_successful_window_start": result[0],
            "last_successful_window_end": result[1],
            "last_successful_run_id": result[2]
        }
    return None
    

def advance_checkpoint(
    connection,
    pipeline_name,
    dataset_id,
    window_start,
    window_end,
    run_id
)-> None:
    INSERT_INGESTION_CHECKPOINT = f"""
        INSERT INTO {INGESTION_CHECKPOINTS_TABLE} (pipeline_name, dataset_id, last_successful_window_start, last_successful_window_end, last_successful_run_id)
        VALUES (%s, %s, %s, %s, %s)
        """ 
    cursor = connection.cursor()
    cursor.execute(INSERT_INGESTION_CHECKPOINT, (pipeline_name, dataset_id, window_start, window_end, run_id))    
