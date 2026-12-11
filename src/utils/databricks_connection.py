import os
import certifi
from dotenv import load_dotenv
from databricks import sql
from src.utils.logging import get_logger

logger = get_logger(__name__)

load_dotenv()


def get_databricks_connection() -> str | None:
    
    logger.info("Connecting to Databricks...")

    with sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
         _tls_trusted_ca_file=certifi.where(),
    ) as connection:
        logger.info("Connection established!")
        
        return connection
