from datetime import datetime, timezone

from databricks import sql

CATALOG = "energy"
METADATA_SCHEMA = "metadata"

INGESTION_CHECKPOINTS_TABLE = (
    f"{CATALOG}.{METADATA_SCHEMA}.ingestion_checkpoints"
)

def get_checkpoint(): 
    #To be implemented
    pass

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
