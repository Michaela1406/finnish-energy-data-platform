# To implement: create_run(), update_run_status(), get_run()

from datetime import datetime, timezone
import uuid
from databricks import sql
from src.utils.logging import get_logger
logger = get_logger(__name__)

CATALOG = "energy"
METADATA_SCHEMA = "metadata"

INGESTION_RUNS_TABLE = f"{CATALOG}.{METADATA_SCHEMA}.ingestion_runs"

def create_run(
    connection,
    pipeline_name: str,
    dataset_id: str,
    status: str,
    window_start: datetime,
    window_end: datetime,
    started_at: datetime
) -> str:
    
    if not (pipeline_name and dataset_id and status and window_start and window_end and started_at):
        raise ValueError("All parameters must be provided.")
    

    run_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)

    query = f"""
        INSERT INTO {INGESTION_RUNS_TABLE}
        (
            run_id,
            pipeline_name,
            dataset_id,
            status,
            window_start,
            window_end,
            started_at,
            created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """

    params = (
        run_id,
        pipeline_name,
        dataset_id,
        status,
        window_start,
        window_end,
        started_at,
        now,
    )

    try:
        with connection.cursor() as cursor:
            logger.info(
                "Inserting ingestion run with run_id: %s",
                run_id,
            )
            cursor.execute(query, params)

        logger.info("Ingestion run with status '%s' created successfully: %s", status, run_id)

        return run_id

    except Exception:
        logger.exception("Failed to create ingestion run: %s", run_id)
        raise


def update_run_status(connection,
    run_id: str,
    status: str,
    raw_records_count: int | None = None,
    bronze_records_inserted: int | None = None,
    completed_at: datetime | None = None,
):
    
    if not run_id:
        raise ValueError("run_id must be provided.")
    if not status:
        raise ValueError("status must be provided.")
    
    now = datetime.now(timezone.utc)
    
    logger.info(
        "Updating ingestion run status for run_id %s with ...",
        run_id,
    )
    
    if raw_records_count is not None and bronze_records_inserted is None and completed_at is None:
        
        logger.info("... status: %s and raw_records_count: %s", status, raw_records_count)
        
        query = f"""
            UPDATE {INGESTION_RUNS_TABLE}
            SET status = ?,
                raw_records_count = ?,
                updated_at = ?
            WHERE run_id = ?
        """
        params = (
            status,
            raw_records_count,
            now,
            run_id,
        )
        
    elif bronze_records_inserted is not None and raw_records_count is None and completed_at is None:
        
        logger.info("... status: %s and bronze_records_inserted: %s", status, bronze_records_inserted)
        
        query = f"""
            UPDATE {INGESTION_RUNS_TABLE}
            SET status = ?,
                bronze_records_inserted = ?,
                updated_at = ?
            WHERE run_id = ?
        """
        params = (
            status,
            bronze_records_inserted,
            now,
            run_id,
        )
        
    elif completed_at is not None and raw_records_count is None and bronze_records_inserted is None:
        
        logger.info("... status: %s and completed_at: %s", status, completed_at)
        
        query = f"""
            UPDATE {INGESTION_RUNS_TABLE}
            SET status = ?,
                completed_at = ?,
                updated_at = ?
            WHERE run_id = ?
        """
        params = (
            status,
            completed_at,
            now,
            run_id,
        )

    try:
        with connection.cursor() as cursor:
            cursor.execute(query, params)

        logger.info("Ingestion run status updated successfully: %s", run_id)
        
        return True

    except Exception:
        logger.exception("Failed to update ingestion run status: %s", run_id)
        raise



def get_run():
    # To be implemented
    pass