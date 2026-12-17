import os
import logging
from databricks import sql

logging.basicConfig(level=logging.DEBUG)

token = os.getenv("DATABRICKS_TOKEN")

print("PAT available:", bool(token))
print("PAT prefix:", token[:4] if token else None)

connection = sql.connect(
    server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=token,
)

print("Connection established:", connection)

connection.close()