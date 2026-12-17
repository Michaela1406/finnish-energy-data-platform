import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.utils.databricks_connection import get_databricks_connection, get_databricks_workspace_client

from src.ingestion.fingrid_client import FingridClient
from src.storage.save_json_locally import save_json
from src.metadata.schema import initialize_metadata_tables
from src.metadata.run_manager import create_run, update_run_status
from src.metadata.checkpoint_manager import advance_checkpoint
from src.utils.config import get_api_key, get_incremental_window
from src.utils.logging import get_logger

from src.storage.databricks_raw_storage import upload_raw_file
from src.storage.databricks_bronze_storage import write_to_bronze

from src.metadata.schema import initialize_metadata_tables

logger = get_logger(__name__)

DATASET_ID = 193
PIPELINE_NAME = "consumption_ingestion"

INGESTION_DIR = Path("raw_data/consumption/ingestion")  # Replace with the desired path for raw consumption data

VOLUME_PATH = ("/Volumes/energy/raw/fingrid/consumption/ingestion")


def ingest_consumption(
    window_start: datetime,
    window_end: datetime,
) -> None:
    """Fingrid data ingestion package."""
    
    if not window_start or not window_end:
        raise ValueError("Both window_start and window_end must be provided.")
    
    started_at = datetime.now(timezone.utc)
    
    logger.info("Starting ingestion at %s for consumption data for window %s to %s", started_at, window_start, window_end)
    
    run_id = None
    bronze_committed = False
    
    with get_databricks_connection() as connection:
    
        try:
            # 1. Ensure metadata tables exist
            initialize_metadata_tables(connection)
            
            logger.info("1. Metadata tables initialized successfully.")

            # 2. Register ingestion run
            run_id = create_run(
                connection=connection,
                pipeline_name=PIPELINE_NAME,
                dataset_id=DATASET_ID,
                status="RUNNING",
                window_start=window_start,
                window_end=window_end,
                started_at=started_at
            )
            logger.info("2. Ingestion run created successfully with run_id: %s", run_id)

            # 3. Extract data from Fingrid
            api_key = get_api_key()
            client = FingridClient(api_key=api_key)
        
            records = client.get_dataset(
                dataset_id=DATASET_ID,
                start_time=window_start,
                end_time=window_end,
            )
            
            logger.info("3. Extracted %s records from Fingrid.", len(records))
            
            # 4. Persist raw data
            output_path = INGESTION_DIR / f"{run_id}.json"

            save_json(output_path, records)  
            
            logger.info("Records saved to %s", output_path)

            upload_raw_file(output_path,VOLUME_PATH) #To be rebuild to discard the need of local storage
            
            logger.info("Raw file uploaded to: %s", VOLUME_PATH)

            update_run_status(
                connection,
                run_id,
                status="RAW_UPLOADED",
                raw_records_count=len(records),
            )
            
            logger.info("4. Raw data uploaded successfully.")
            
            # 5. Persist data to Bronze
            # Performs an idempotent MERGE.
            inserted_count = write_to_bronze(
                connection=connection,
                records=records,
                run_id=run_id,
                dataset_id=DATASET_ID,
            )
            
            logger.info("Inserted count for this batch: %s", inserted_count)
            
            # Set this immediately after Bronze persistence
            # has been verified.
            bronze_committed = True
            
            logger.debug("Bronze committed flag set to %s", bronze_committed)
            
            # Record successful Bronze persistence
            update_run_status(
                connection,
                run_id,
                status="BRONZE_COMMITTED",
                bronze_records_inserted=inserted_count,
            )
            
            logger.info("5. Bronze data committed successfully.")

            # 6. Advance checkpoint only after Bronze commit
            advance_checkpoint(
                connection=connection,
                pipeline_name=PIPELINE_NAME,
                dataset_id=DATASET_ID,
                window_start=window_start,
                window_end=window_end,
                run_id=run_id,
            )

            logger.info("6. Checkpoint advanced successfully.")
            
            # 7. Mark ingestion run as successful
            completed_at = datetime.now(timezone.utc)

            update_run_status(
                connection,
                run_id,
                status="SUCCESS",
                completed_at=completed_at,
            )

            logger.info("7. Ingestion completed successfully: %s", run_id)
            

        except Exception as exc:

            if run_id is not None:
                try:
                    completed_at = datetime.now(timezone.utc)

                    update_run_status(
                        connection,
                        run_id,
                        status="FAILED",
                        completed_at=completed_at,
                        error_message=str(exc),
                    )

                except Exception as metadata_error:
                    logger.exception(
                        "Could not update failed run %s: %s",
                        run_id,
                        metadata_error,
                    )

            raise
        
    


def determine_incremental_window():
    logger.info("Determining the incremental ingestion window based on the latest bronze timestamp.")
    
    latest_timestamp = get_incremental_window()

    if latest_timestamp is None:
        # First run: choose a sensible initial backfill window.
        window_end = datetime.now(timezone.utc)
        window_start = window_end - timedelta(days=1)
    else:
        # Handle a datetime returned by the SQL connector.
        if isinstance(latest_timestamp, str):
            latest_timestamp = datetime.fromisoformat(
                latest_timestamp.replace("Z", "+00:00")
            )

        if latest_timestamp.tzinfo is None:
            latest_timestamp = latest_timestamp.replace(
                tzinfo=timezone.utc
            )

        # Re-fetch recent records to capture late updates.
        window_start = latest_timestamp - timedelta(minutes=30)
        window_end = datetime.now(timezone.utc)
        
        logger.info(f"Incremental ingestion window determined: window_start={window_start}, window_end={window_end}")

    return window_start, window_end
    
if __name__ == "__main__":
    # Ensure the incremental window is determined before ingestion
    #window_start, window_end = determine_incremental_window()
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(hours=1)
    ingest_consumption(window_start=start_time, window_end=end_time)

    

