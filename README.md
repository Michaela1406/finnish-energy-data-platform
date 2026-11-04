# Finnish Energy Data Platform

An end-to-end data engineering portfolio project built around Finnish electricity consumption data from **Fingrid**.

The project demonstrates how to build a data pipeline from API ingestion and raw data storage to data transformation, validation and analytics using **Python, PySpark, Databricks and Delta Lake**.

The focus is on applying data engineering principles in practice, including reliable API ingestion, incremental processing, idempotent writes, data quality and maintainable code.

> **Project status: Milestone 2 — in progress**
>
> The core medallion pipeline is implemented, including historical backfill, incremental API ingestion, automated raw file uploads to Databricks, Silver-layer validation and Gold-layer aggregations. The next development steps focus on more robust ingestion state management, expanded data quality checks, testing and automation.

---

## Architecture

The project follows the **medallion architecture**, separating raw data ingestion, data cleaning and analytical transformations.

```text
                   Fingrid API
                       |
                       v
                Python API Client
                - Authentication
                - Pagination
                - Retry logic
                       |
                       v
               Raw JSON files
                 (local storage)
                       |
                       v
             Databricks Volume
              (Unity Catalog)
                       |
                       v
                +----------+
                |  Bronze  |
                | Raw Delta|
                +----------+
                       |
                       v
                +----------+
                |  Silver  |
                | Cleaned  |
                | Validated|
                +----------+
                       |
                       v
                +----------+
                |   Gold   |
                |Analytics |
                | Aggregates|
                +----------+
```

### Medallion layers

| Layer | Purpose |
|---|---|
| **Bronze** | Source data stored in Delta format with minimal transformation |
| **Silver** | Cleaned, typed, deduplicated and validated data |
| **Gold** | Aggregated data designed for analytics and reporting |

The project uses Databricks Unity Catalog to organize data and manage the different layers.

---

## Data Source

The project uses electricity consumption data from **Fingrid**, the Finnish transmission system operator.

- **Dataset:** 193 — Electricity consumption
- **Source:** Fingrid Open Data API
- **Measurement frequency:** Approximately 3-minute intervals
- **Data format:** JSON
- **Time handling:** UTC

Each measurement contains:

| Field | Description |
|---|---|
| `datasetId` | Fingrid dataset identifier |
| `startTime` | Start of measurement interval |
| `endTime` | End of measurement interval |
| `value` | Electricity consumption (MW) |

The expected measurement frequency makes it possible to investigate data completeness by comparing actual measurements with expected timestamps.

---

## Technologies

### API ingestion and backend
- Python
- REST APIs
- JSON
- Requests
- urllib3
- Python logging

### Data processing
- PySpark
- SQL
- Delta Lake

### Data platform
- Databricks
- Unity Catalog
- Databricks Volumes
- Databricks SQL Connector
- Databricks SDK

### Testing and development
- pytest
- responses (HTTP mocking)
- Git and GitHub
- Python virtual environments
- Environment variables
- Modular Python code

### Planned improvements
- Ingestion checkpointing and run metadata
- Expanded data quality monitoring
- Automated pipeline execution
- CI/CD with GitHub Actions
- Pipeline observability and orchestration

---

## Project Structure

```text
finnish-energy-data-platform/
│
├── src/
│   ├── debugging/
│   │   ├── databricks_api_investigation.py
│   │   └── raw_data_investigation.py
│   │
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── backfill_consumption.py
│   │   ├── databricks_volume.py
│   │   ├── fingrid_client.py
│   │   └── ingest_consumption.py
│   │
│   └── utils/
│       ├── config.py
│       └── logging.py
│
├── databricks/
│   ├── 01_bronze_consumption.ipynb
│   ├── 02_silver_consumption.ipynb
│   └── 03_gold_consumption.ipynb
│
├── tests/
│   └── test_fingrid_client.py
│
├── .env.example
├── .gitignore
├── pytest.ini
├── requirements.txt
├── requirements-dev.txt
└── README.md
```

---

## Pipeline Implementation

### 1. API ingestion

A reusable Python client retrieves electricity consumption data from the Fingrid Open Data API.

The client supports:

- API authentication using an environment variable
- Pagination to retrieve all available records for a requested time window
- Configurable request timeouts
- Retry handling for transient HTTP and network errors
- Exponential backoff with jitter
- Respecting the API's `Retry-After` header
- Structured logging and custom API exceptions

The retry policy targets temporary errors such as HTTP 429 and 5xx responses rather than retrying every failed request.

The retrieved data is saved as JSON files locally before being uploaded to Databricks.

### 2. Historical backfill

A separate backfill module retrieves historical consumption data in daily batches.

The backfill implementation includes:

- Daily API requests
- Separate JSON files for each day
- Skipping days for which an output file already exists
- Expected measurement timestamp generation
- Completeness analysis
- Detection of missing intervals, duplicate records and unexpected timestamps
- CSV reports for further investigation

For a complete UTC day, the expected number of measurements is 480, based on the three-minute measurement frequency.

The completeness analysis helps distinguish between missing source data and potential ingestion issues.

### 3. Automated raw data upload

The ingestion process uploads raw JSON files to a Databricks Volume using the Databricks SDK.

The upload implementation:

- Checks that the local file exists
- Checks whether the target directory is accessible
- Creates the target directory if necessary
- Generates a unique remote filename
- Uploads the file without overwriting existing files

Raw data is stored in the following Unity Catalog Volume structure:

```text
/Volumes/energy/raw/fingrid/consumption/
    ├── backfill/
    └── ingestion/
```

This separates historical backfill data from files generated by incremental ingestion.

### 4. Incremental ingestion

The incremental ingestion process currently determines the next ingestion window using the latest measurement timestamp in the Bronze table.

The implementation:

1. Queries the maximum `startTime` in `energy.bronze.consumption`.
2. Uses a 30-minute lookback window to re-fetch recent measurements.
3. Retrieves the data from the Fingrid API.
4. Saves the response as a local JSON file.
5. Uploads the raw file to the Databricks Volume.

For the initial run, the process retrieves the previous 24 hours.

The lookback window helps capture late-arriving or corrected measurements without repeatedly fetching the entire historical dataset.

**Planned improvement: ingestion checkpointing**

Using the latest event timestamp in Bronze as the ingestion progress indicator has limitations: it does not prove that an entire ingestion window was successfully processed.

The next step is to introduce a separate checkpoint and run-history table to track:

- Ingestion run ID
- Requested time window
- Run status
- Start and completion timestamps
- Number of records received and processed
- Processing outcome

The checkpoint will only advance after the required persistence operations have succeeded.

This will separate ingestion progress from measurement timestamps and provide a more reliable recovery mechanism when pipeline executions fail.

### 5. Bronze layer

The Bronze layer stores the retrieved Fingrid measurements in a Delta table.

**Table:**

```text
energy.bronze.consumption
```

The Bronze notebook:

- Reads historical backfill and incremental ingestion JSON files from their respective Volume directories
- Handles both raw response structures
- Combines the incoming datasets
- Converts timestamps and dataset identifiers to appropriate data types
- Creates the Bronze Delta table if it does not exist

The ingestion uses Delta Lake `MERGE` to implement upsert behaviour.

The measurement key consists of:

```python
KEY_COLUMNS = [
    "datasetId",
    "startTime",
    "endTime"
]
```

Existing measurements are updated when a matching key is found, while new measurements are inserted.

This supports idempotent processing and allows corrected source values to be reflected in Bronze without creating duplicate measurement records.

### 6. Silver layer

The Silver layer transforms Bronze data into a cleaner and more consistent analytical structure.

**Tables:**

```text
energy.silver.consumption
energy.silver.consumption_quarantine
```

Current transformations and validation include:

- Explicit data type casting
- Standardized column naming
- Timestamp conversion
- Required-field validation
- Validation of measurement intervals
- Expected dataset ID validation
- Negative consumption value validation
- Duplicate removal

Invalid records are separated into a quarantine table instead of being silently discarded.

The quarantine records include information about the validation failure and the time they were quarantined.

The current implementation also calculates measurement interval lengths and investigates intervals that differ from the expected three minutes. This is an area for further development in the validation rules.

### 7. Gold layer

The Gold layer contains analytical aggregations derived from the validated Silver data.

The current implementation produces hourly and daily consumption tables.

**Hourly consumption:**

```text
energy.gold.hourly_consumption
```

Metrics include:
- Average consumption
- Minimum consumption
- Maximum consumption
- Number of measurements

**Daily consumption:**

```text
energy.gold.daily_consumption
```

Metrics include:
- Average consumption
- Minimum consumption
- Maximum consumption
- Number of measurements
- Expected number of measurements
- Data completeness percentage

The daily completeness metric compares the actual measurement count with the expected number of measurements (480 for a complete UTC day).

The current Gold implementation rebuilds the aggregation tables using overwrite operations. Incremental transformation and more robust completeness handling are planned improvements.

---

## Data Quality and Reliability

Data quality is treated as part of the pipeline rather than only as a final analytics concern.

The current implementation covers several areas:

| Quality dimension | Current approach |
|---|---|
| Completeness | Historical backfill analysis and daily completeness metrics |
| Validity | Required fields, data types and timestamp validation |
| Consistency | Dataset ID and measurement interval checks |
| Uniqueness | Duplicate removal and Delta MERGE using measurement keys |
| Accuracy | Basic domain validation, with further checks planned |
| Timeliness | Lookback window to capture late-arriving measurements |

A key finding during development was that a successful API response does not necessarily mean that all expected measurements have been received.

For example, a complete UTC day should contain 480 measurements, but API investigations have revealed days with fewer unique measurements.

This motivates further development of automated completeness checks and ingestion monitoring.

**Planned data quality improvements:**

- Compare actual and expected measurement timestamps for each ingestion window.
- Track missing intervals and completeness percentages.
- Expand validation rules in Silver.
- Store ingestion quality metrics alongside run metadata.
- Introduce configurable quality thresholds.
- Improve monitoring and investigation of quarantined records.

---

## Testing

The Python API client is tested using `pytest` and `responses`.

The current test suite covers:

- Successful API responses
- Pagination across multiple pages
- Empty API responses
- Pagination termination
- HTTP errors
- Request timeouts
- Retry behaviour (503 followed by success)
- Retry exhaustion
- Authentication errors (401)
- Invalid JSON responses

HTTP requests are mocked so that the tests do not depend on the availability of the external Fingrid API.

Run the tests locally with:

```bash
pip install -r requirements-dev.txt
pytest
```

Further testing is planned for the ingestion workflow, data transformations and data quality rules.

---

## Configuration

API credentials and Databricks connection details are provided through environment variables rather than hardcoded in the source code.

The project uses the following configuration variables:

```text
FINGRID_API_KEY
DATABRICKS_SERVER_HOSTNAME
DATABRICKS_HTTP_PATH
DATABRICKS_TOKEN
```

Create a local `.env` file based on `.env.example` and provide your own credentials.

The `.env` file and raw data files are excluded from version control.

---

## Current Progress and Roadmap

### Milestone 1 — Core data pipeline

- [x] Fingrid API client
- [x] API authentication
- [x] API pagination
- [x] Retry logic and error handling
- [x] Raw JSON ingestion
- [x] Historical backfill
- [x] Backfill completeness investigation and reporting
- [x] Databricks and Unity Catalog setup
- [x] Databricks Volume integration
- [x] Bronze Delta layer
- [x] Silver transformation layer
- [x] Basic data validation
- [x] Quarantine for invalid records
- [x] Gold hourly and daily aggregations

### Milestone 2 — Incremental processing and data quality

- [x] Larger historical dataset
- [x] Incremental API ingestion
- [x] Automated raw file upload to Databricks
- [x] Idempotent Bronze processing using Delta MERGE
- [x] Initial API client unit tests
- [ ] Separate ingestion checkpoint and run-history table
- [ ] More robust ingestion completeness checks
- [ ] Expanded Silver data quality validation
- [ ] Improved testing of pipeline components
- [ ] Automated pipeline execution
- [ ] CI/CD with GitHub Actions

### Milestone 3 — Automation and observability

- [ ] Pipeline orchestration
- [ ] Monitoring and pipeline observability
- [ ] Data quality monitoring and alerting
- [ ] Incremental Silver and Gold processing
- [ ] Improved historical correction handling
- [ ] Analytics and dashboard layer
- [ ] Further cloud architecture improvements

---

## Why I Built This

I wanted to bridge the gap between my background in software development and data analysis and my growing interest in data engineering.

Rather than focusing only on individual tools or theoretical concepts, I wanted to build a practical project where I could explore how the different components of a data platform work together.

The project has given me the opportunity to work with API integrations, data ingestion, cloud-based storage, distributed data processing, data modelling, data quality and testing.

I am developing it incrementally, focusing on understanding the engineering decisions behind each component and improving reliability and maintainability as the project evolves.

---

## Disclaimer

This is a personal learning and portfolio project. The architecture is intentionally simplified, and some production-oriented capabilities, such as orchestration, automated monitoring and dedicated ingestion checkpointing, are still under development.