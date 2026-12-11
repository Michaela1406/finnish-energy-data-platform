# To implement: create_run(), update_run_status(), get_run()

from datetime import datetime, timezone
import uuid

from databricks import sql

CATALOG = "energy"
METADATA_SCHEMA = "metadata"

INGESTION_RUNS_TABLE = f"{CATALOG}.{METADATA_SCHEMA}.ingestion_runs"

def create_run(connection,
    pipeline_name: str,
    dataset_id: str,
    status: str,
    window_start: datetime,
    window_end: datetime,
) -> str:
    run_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    
    INSERT_INGESTION_RUN = f"""
    INSERT INTO {INGESTION_RUNS_TABLE} (run_id, pipeline_name, dataset_id, status, window_start, window_end, created_at)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    """ 
    cursor = connection.cursor()
    
    cursor.execute(INSERT_INGESTION_RUN, (run_id, pipeline_name, dataset_id, status, window_start, window_end, now))    
    
    return run_id



def update_run_status(connection,
    run_id: str,
    status: str,
    raw_records_count: int 
) -> None:
    now = datetime.now(timezone.utc)
    
    UPDATE_INGESTION_RUN_STATUS = f"""
    UPDATE {INGESTION_RUNS_TABLE}
    SET status = %s,
        raw_records_count = %s,
        updated_at = %s
    WHERE run_id = %s
    """
    cursor = connection.cursor()
    cursor.execute(UPDATE_INGESTION_RUN_STATUS, (status, raw_records_count, now, run_id))

def get_run():
    # To be implemented
    pass