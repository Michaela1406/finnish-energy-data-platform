import os
from dotenv import load_dotenv
from databricks import sql
from src.utils.logging import get_logger

from src.utils.databricks_connection import get_databricks_connection

logger = get_logger(__name__)

load_dotenv()


def get_api_key() -> str:
    """Retrieve the Fingrid API key from environment variables."""
    
    api_key = os.getenv("FINGRID_API_KEY")
    
    if not api_key:
        raise RuntimeError("FINGRID_API_KEY environment variable is not set")
    
    return api_key

def get_ingestion_lookback_minutes() -> int:
    """Retrieve the ingestion lookback window in minutes from environment variables."""
    value = int(
        os.getenv("INGESTION_LOOKBACK_MINUTES", "30")
    )

    if value < 0:
        raise ValueError(
            "INGESTION_LOOKBACK_MINUTES must be non-negative"
        )

    return value

def get_incremental_window() -> str | None:
    """Retrieve the latest timestamp from the bronze consumption table in Databricks."""
    
    connection = get_databricks_connection()

    with connection.cursor() as cursor:
        logger.info("Cursor created!")            
        cursor.execute("""
        SELECT
            COUNT(*) AS record_count,
            MAX(startTime) AS latest_timestamp
        FROM energy.bronze.consumption
    """)
        result = cursor.fetchone()
        
    logger.info(f"Record count: {result[0]}")
    logger.info(f"Latest timestamp: {result[1]}")
    
    logger.info(f"Latest bronze timestamp found in Databricks energy.bronze.consumption: {result[1] if result else None}")
    return result[1] if result else None
