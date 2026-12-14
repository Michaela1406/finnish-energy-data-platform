from datetime import datetime, timezone
from src.utils.logging import get_logger
from datetime import datetime, timezone
from math import isfinite

logger = get_logger(__name__)

BRONZE_TABLE = "energy.bronze.consumption"


def _to_utc_datetime(value):
    """Convert ISO timestamps or datetime objects to UTC."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if not isinstance(value, datetime):
        raise ValueError(f"Invalid timestamp: {value}")

    if value.tzinfo is None:
        raise ValueError("Timestamps must include timezone information.")

    return value.astimezone(timezone.utc)


def _sql_string(value):
    """Safely escape a string for a SQL literal."""
    return "'" + str(value).replace("'", "''") + "'"


def _sql_integer(value):
    """Format an integer as a SQL literal."""
    return str(int(value))


def sql_double(value):
    """Format a double-precision number as a SQL literal."""
    return repr(float(value))


def _sql_timestamp(value):
    """Format a UTC datetime as a Databricks SQL timestamp literal."""
    timestamp = _to_utc_datetime(value)
    formatted = timestamp.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"TIMESTAMP '{formatted}'"


def write_to_bronze(
    connection,
    records: list,
    run_id: str,
    dataset_id: str = "193",
    batch_size: int = 500,
) -> int:
    """
    Insert new Fingrid measurements into the Bronze Delta table.

    Uses an insert-only MERGE to ensure idempotency.

    Natural key:
        datasetId + windowStartTime + windowEndTime

    Args:
        connection: Active Databricks SQL connection.
        records: List of Fingrid API measurement dictionaries.
        run_id: ID of the current ingestion run.
        dataset_id: Fingrid dataset ID.
        batch_size: Maximum number of records per MERGE.

    Returns:
        Number of records identified as newly inserted.

    Raises:
        ValueError: If records contain invalid or duplicate measurements.
        Exception: If Databricks persistence fails.
    """

    if not run_id:
        raise ValueError("run_id cannot be empty.")

    if batch_size < 1:
        raise ValueError("batch_size must be greater than zero.")

    if not records:
        return 0

    # 1. Normalize and validate records
    normalized_records = {}

    for record in records:
        # Adjust these source field names if your Fingrid
        # API response uses a different naming convention.
        start_time = _to_utc_datetime(
            record.get("windowStartTime", record.get("startTime"))
        )
        end_time = _to_utc_datetime(
            record.get("windowEndTime", record.get("endTime"))
        )
        value = float(record["value"])

        if start_time >= end_time:
            raise ValueError("windowStartTime must precede windowEndTime.")

        if not isfinite(value):
            raise ValueError(f"Invalid measurement value: {value}")

        key = (str(dataset_id), start_time, end_time)

        normalized = {
            "datasetId": str(dataset_id),
            "windowStartTime": start_time,
            "windowEndTime": end_time,
            "value": value,
            "run_id": run_id,
        }

        # Prevent duplicate source keys in the same MERGE.
        if key in normalized_records:
            if normalized_records[key]["value"] != value:
                raise ValueError(
                    f"Conflicting measurements for key: {key}"
                )
            continue

        normalized_records[key] = normalized

    rows = list(normalized_records.values())

    with connection.cursor() as cursor:
        inserted_count = 0

        try:
            # 2. Ensure timestamps are interpreted as UTC
            cursor.execute("SET TIME ZONE 'UTC'")

            # 3. Process records in batches
            for batch_start in range(0, len(rows), batch_size):
                batch = rows[batch_start:batch_start + batch_size]

                values = []

                for row in batch:
                    values.append(
                        f"""(
                            {_sql_integer(row["datasetId"])},
                            {_sql_timestamp(row["windowStartTime"])},
                            {_sql_timestamp(row["windowEndTime"])},
                            {sql_double(row["value"])},
                            {_sql_string(row["run_id"])}
                        )"""
                    )

                # 4. Create temporary staging view
                staging_sql = f"""
                    CREATE OR REPLACE TEMP VIEW staging_consumption AS

                    SELECT *
                    FROM VALUES
                        {", ".join(values)}
                    AS source(
                        datasetId,
                        windowStartTime,
                        windowEndTime,
                        value,
                        run_id
                    )
                """

                cursor.execute(staging_sql)

                # 5. Count records that do not already exist
                count_sql = f"""
                    SELECT COUNT(*)
                    FROM staging_consumption AS source
                    LEFT ANTI JOIN {BRONZE_TABLE} AS target
                        ON target.datasetId = source.datasetId
                        AND target.startTime = source.windowStartTime
                        AND target.endTime = source.windowEndTime
                """

                cursor.execute(count_sql)
                batch_inserted = cursor.fetchone()[0]
                
                logger.info(f"Batch inserted count: {batch_inserted}")

                # 6. Insert only previously unseen measurements
                merge_sql = f"""
                    MERGE INTO {BRONZE_TABLE} AS target

                    USING staging_consumption AS source

                    ON target.datasetId = source.datasetId
                        AND target.startTime = source.windowStartTime
                        AND target.endTime = source.windowEndTime

                    WHEN NOT MATCHED THEN
                        INSERT (
                            datasetId,
                            startTime,
                            endTime,
                            value,
                            runID
                        )
                        VALUES (
                            source.datasetId,
                            source.windowStartTime,
                            source.windowEndTime,
                            source.value,
                            source.run_id
                        )
                """

                cursor.execute(merge_sql)

                inserted_count += batch_inserted
                
            logger.info(f"Total inserted count: {inserted_count}")

            return inserted_count

        except Exception as e:
            logger.exception("Failed to insert batch into bronze table")
            raise
    
    
    
