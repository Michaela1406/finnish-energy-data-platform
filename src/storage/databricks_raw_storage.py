import os
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from src.utils.logging import get_logger
from src.utils.databricks_connection import get_databricks_workspace_client

logger = get_logger(__name__)

load_dotenv()


def upload_raw_file(
    local_path: str | Path, 
    volume_path: str | Path) -> str:
    """Upload a local raw-data file to a Databricks Volume."""
    
    if not local_path:
        raise ValueError("local_path must be provided")
    if not volume_path:
        raise ValueError("volume_path must be provided")
    
    logger.info(f"Uploading raw file to {volume_path} on Databricks")
    
    local_file = Path(local_path)
    
    logger.info(f"Local raw file name {local_file.name}")

    if not local_file.is_file():
        raise FileNotFoundError(
            f"Raw data file not found: {local_file}"
        )

    # Give each upload a unique name so reruns don't
    # accidentally overwrite an earlier raw-data snapshot.
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    remote_name = f"{local_file.stem}_{timestamp}{local_file.suffix}"
    logger.info(f"Remote name for upload: {remote_name}")
    remote_path = f"{volume_path}/{remote_name}"
    
    workspace = get_databricks_workspace_client()
    
    try:
        entries = workspace.files.list_directory_contents(
            volume_path
        )
        
        if not entries:
            logger.info(f"No files found in directory: {volume_path}")
        count_names = sum(1 for entry in entries if not entry.is_directory)
        logger.debug(f"Number of files in directory: {count_names}")

        logger.info(f"Directory is accessible: {volume_path}")

    except:
        logger.info(f"Creating remote directory {volume_path} on Databricks")  #Better error handling to be added here
        workspace.files.create_directory(volume_path)
    
    logger.debug(f"Uploading file to remote path {remote_path}")
    
    try:
        workspace.files.upload_from(
            remote_path,
            str(local_file.resolve()),
            overwrite=False,
        )

        logger.info(f"Uploaded {local_file.name} to {remote_path}")

    except Exception as exc:
        logger.exception(f"Failed to upload {local_file.name} to {remote_path}")
        raise RuntimeError(f"Failed to upload {local_file.name} to {remote_path}") from exc