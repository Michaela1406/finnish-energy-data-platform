import os
import certifi
from dotenv import load_dotenv
from databricks import sql
from databricks.sdk import WorkspaceClient
from src.utils.logging import get_logger

logger = get_logger(__name__)

load_dotenv()


def get_databricks_connection() -> sql.Connection:
    
    logger.info("Connecting to Databricks...")

    with sql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
         _tls_trusted_ca_file=certifi.where(),
    ) as connection:
        logger.info("Connection established!")
        
        return connection
    
def get_databricks_workspace_client() -> WorkspaceClient:
    logger.info("Creating Databricks WorkspaceClient...")
    client = WorkspaceClient(
        host=f"https://{os.environ['DATABRICKS_SERVER_HOSTNAME']}",
        token=os.environ['DATABRICKS_TOKEN']
    )
    logger.info("WorkspaceClient created!")
    return client
