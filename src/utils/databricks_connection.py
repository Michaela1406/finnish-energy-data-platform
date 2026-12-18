import os
import certifi
from dotenv import load_dotenv
from databricks import sql
from databricks.sdk import WorkspaceClient
from contextlib import contextmanager
from src.utils.logging import get_logger

# Load environment variables
load_dotenv()

# Configure trusted CA certificates
os.environ["SSL_CERT_FILE"] = certifi.where()
os.environ["REQUESTS_CA_BUNDLE"] = certifi.where()

logger = get_logger(__name__)


@contextmanager
def get_databricks_connection():
    """
    Establish and manage a Databricks SQL connection.

    The connection remains open within the context manager
    and is automatically closed when leaving the context.
    """

    connection = None

    try:
        logger.info("Connecting to Databricks...")

        connection = sql.connect(
            server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
            http_path=os.getenv("DATABRICKS_HTTP_PATH"),
            access_token=os.getenv("DATABRICKS_TOKEN"),
        )

        logger.info("Connection established!")

        yield connection

    except Exception:
        logger.exception("Databricks connection or operation failed.")
        raise

    finally:
        if connection is not None:
            connection.close()
            logger.info("Databricks connection closed.")


    
def get_databricks_workspace_client() -> WorkspaceClient:
    """Create and return a Databricks WorkspaceClient."""
    
    logger.info("Creating Databricks WorkspaceClient...")
    
    try:
        client = WorkspaceClient(
            host=f"https://{os.environ['DATABRICKS_SERVER_HOSTNAME']}",
            token=os.environ['DATABRICKS_TOKEN']
        )
        logger.info("WorkspaceClient created!")
        return client
    
    except Exception:
        logger.exception("Failed to create Databricks WorkspaceClient.")
        raise
