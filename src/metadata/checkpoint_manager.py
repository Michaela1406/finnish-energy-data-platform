from datetime import datetime, timezone

from databricks import sql

from src.utils.logging import get_logger

logger = get_logger(__name__)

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
    if not pipeline_name:
        raise ValueError("pipeline_name must be provided")
    if not dataset_id:
        raise ValueError("dataset_id must be provided")
    
    SELECT_CHECKPOINT = f"""
        SELECT last_successful_window_start, last_successful_window_end, last_successful_run_id
        FROM {INGESTION_CHECKPOINTS_TABLE}
        WHERE pipeline_name = ? AND dataset_id = ?
        ORDER BY last_successful_window_start DESC
        LIMIT 1
    """
    
    params = (pipeline_name, dataset_id)
    
        
    try:
        with connection.cursor() as cursor:
            logger.info(
                "Fetching checkpoint for pipeline_name: %s, dataset_id: %s",
                pipeline_name,
                dataset_id,
            )
            cursor.execute(SELECT_CHECKPOINT, params)
            
            result = cursor.fetchone()
            
            if result:
                logger.info("Checkpoint fetched successfully for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
                return {
                    "last_successful_window_start": result[0],
                    "last_successful_window_end": result[1],
                    "last_successful_run_id": result[2]
                }
            logger.info("No checkpoint found for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
            return None

    except Exception:
        logger.exception("Failed to fetch checkpoint for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
        raise

    

def advance_checkpoint(
    connection,
    pipeline_name: str,
    dataset_id: str,
    window_start: datetime,
    window_end: datetime,
    run_id: str,
) -> None:
    
    if not pipeline_name:
        raise ValueError("pipeline_name must be provided")
    if not dataset_id:
        raise ValueError("dataset_id must be provided")
    if not window_start:
        raise ValueError("window_start must be provided")
    if not window_end:
        raise ValueError("window_end must be provided")
    if not run_id:
        raise ValueError("run_id must be provided")
    
    updated_at = datetime.now(timezone.utc)
    
    if get_checkpoint(connection, pipeline_name, dataset_id) is None:
    
        INSERT_INGESTION_CHECKPOINT = f"""
            INSERT INTO {INGESTION_CHECKPOINTS_TABLE} (pipeline_name, dataset_id, last_successful_window_start, last_successful_window_end, last_successful_run_id, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
        """ 
        
        params = (pipeline_name, dataset_id, window_start, window_end, run_id, updated_at)
        
        
        try:
            with connection.cursor() as cursor:
                logger.info(
                    "Advancing checkpoint for pipeline_name: %s, dataset_id: %s",
                    pipeline_name,
                    dataset_id,
                )
                cursor.execute(INSERT_INGESTION_CHECKPOINT, params)
                logger.info("Checkpoint advanced successfully for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
        
        except Exception:
            logger.exception("Failed to advance checkpoint for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
        raise
    
    else:
        
        UPDATE_INGESTION_CHECKPOINT = """
                UPDATE energy.metadata.ingestion_checkpoints
                SET
                    last_successful_window_start = ?,
                    last_successful_window_end = ?,
                    last_successful_run_id = ?,
                    updated_at = ?
                WHERE pipeline_name = ?
                  AND dataset_id = ?
            """
        
        params = (
            window_start,
            window_end,
            run_id,
            updated_at,
            pipeline_name,
            dataset_id,
        )
    
        try:
            with connection.cursor() as cursor:
                logger.info(
                    "Advancing checkpoint for pipeline_name: %s, dataset_id: %s",
                    pipeline_name,
                    dataset_id,
                )
                cursor.execute(UPDATE_INGESTION_CHECKPOINT, params)
                logger.info("Checkpoint advanced successfully for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
        
        except Exception:
            logger.exception("Failed to advance checkpoint for pipeline_name: %s, dataset_id: %s", pipeline_name, dataset_id)
            raise

