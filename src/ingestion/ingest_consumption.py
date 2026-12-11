import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.utils.databricks_connection import get_databricks_connection

from src.ingestion.fingrid_client import FingridClient
from src.utils.save_json import save_json
from src.metadata.schema import initialize_metadata_tables
from src.metadata.run_manager import create_run, update_run_status
from src.metadata.checkpoint_manager import advance_checkpoint
from src.utils.config import get_api_key, get_incremental_window
from src.utils.logging import get_logger

from ingestion.databricks_raw_file_uploading import upload_raw_file

from src.metadata.schema import initialize_metadata_tables

logger = get_logger(__name__)

DATASET_ID = 193
PIPELINE_NAME = "consumption_ingestion"

INGESTION_DIR = Path("raw_data/consumption/ingestion")  # Replace with the desired path for raw consumption data

VOLUME_SUB_DIRECTORY = "ingestion"


def ingest_consumption(
    window_start: datetime,
    window_end: datetime,
) -> None:
    """Fingrid data ingestion package."""
    
    logger.info(f"Starting ingestion for consumption data from {window_start} to {window_end}")
    
    connection = get_databricks_connection()
    run_id = None
    bronze_committed = False
    
    try:
        # 1. Ensure metadata tables exist
        initialize_metadata_tables(connection)

        # 2. Register ingestion run
        run_id = create_run(
            connection=connection,
            pipeline_name=PIPELINE_NAME,
            dataset_id=DATASET_ID,
            status="RUNNING",
            window_start=window_start,
            window_end=window_end,
        )

        # 3. Extract data from Fingrid
        api_key = get_api_key()
        client = FingridClient(api_key=api_key)
    
        records = client.get_dataset(
            dataset_id=DATASET_ID,
            window_start=window_start,
            window_end=window_end,
        )
        
        # 4. Persist raw data
        filename = f"consumption_{window_start.strftime('%Y%m%d%H%M%S')}_{window_end.strftime('%Y%m%d%H%M%S')}.json"
        output_path = INGESTION_DIR / filename

        save_json(output_path, records)  
        
        logger.info(f"Finished ingestion for consumption data. Data saved to {output_path}")

        upload_raw_file(output_path,VOLUME_SUB_DIRECTORY) #To be rebuild to discard the need of local storage

        update_run_status(
            connection,
            run_id,
            status="RAW_UPLOADED",
            raw_records_count=len(records),
        )
        
        logger.info("Raw data uploaded successfully.")
        
        # 5. Persist data to Bronze
        # Should perform an idempotent MERGE.
        # To be implemented
        #inserted_count = write_to_bronze(
            #connection=connection,
            #records=records,
        #)
        
        # Set this immediately after Bronze persistence
        # has been verified.
        #bronze_committed = True
        
        # 6. Record successful Bronze persistence
        #update_run_status(
            #connection,
            #run_id,
            #status="BRONZE_COMMITTED",
            #bronze_records_inserted=inserted_count,
        #)
        
        #logger.info("Bronze data committed successfully.")

        # 7. Advance checkpoint only after Bronze commit
        #advance_checkpoint(
            #connection=connection,
            #pipeline_name=PIPELINE_NAME,
            #dataset_id=DATASET_ID,
            #window_start=window_start,
            #window_end=window_end,
            #run_id=run_id,
        #)

        #print(f"Ingestion completed successfully: {run_id}")
        
    except Exception as exc:

        if run_id is not None and not bronze_committed:
            try:
                update_run_status(
                    connection,
                    run_id,
                    status="FAILED",
                    error_message=str(exc),
                )
            except Exception as metadata_error:
                print(
                    f"Could not update failed run {run_id}: "
                    f"{metadata_error}"
                    )

            raise

    finally:
        connection.close()
        
    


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
    start_time = end_time - timedelta(hours=24)
    ingest_consumption(window_start=start_time, window_end=end_time)

    

    
    
