# DataLakeX
### Scalable Financial Data Lake, ETL & Reconciliation Platform

**A production-style data engineering platform for financial data ingestion, Bronze–Silver–Gold processing, transaction reconciliation, analytical warehousing, and pipeline observability.**

**Python · Apache Airflow · PostgreSQL · PyArrow · Parquet · DuckDB · Docker**

---

## 1. Overview

DataLakeX is an end-to-end financial data engineering platform designed to process millions of transaction records through a reliable, batch-oriented data pipeline.

It implements a layered Bronze–Silver–Gold architecture using Apache Airflow for workflow orchestration, Apache Parquet for analytical data storage, and PostgreSQL for dimensional warehousing and operational metadata.

The platform demonstrates practical data engineering capabilities, including:

- Processing millions of financial transaction records using chunk-based ingestion.
- Maintaining source integrity through SHA-256 checksums and batch manifests.
- Standardizing and validating records across data lake layers.
- Reconciling transactions against deterministic simulated external financial feeds.
- Building analytics-ready datasets and dimensional warehouse tables.
- Preventing duplicate and incomplete warehouse loads through idempotency and transactional safeguards.
- Recovering from task failures using Airflow retries.
- Tracking pipeline execution, task attempts, and operational status.

**Verified local execution:** 6.36 million Silver records and 2.68 million Gold reconciliation records, with 2.68 million warehouse fact records and zero duplicate source-record/batch combinations.

The complete environment runs locally using Docker Compose without requiring paid cloud infrastructure.

---

## 2. Business Problem

Financial transaction data is often distributed across multiple systems, including transaction-processing platforms, payment systems, settlement systems, and financial reporting systems.

These systems may contain inconsistent transaction identifiers, amounts, timestamps, transaction statuses, or settlement information.

This creates several data engineering challenges:

| Business challenge | Engineering requirement |
|---|---|
| Large transaction files | Memory-efficient ingestion and processing |
| Inconsistent source records | Schema validation and standardization |
| Invalid transactions | Data quality checks and quarantine |
| Differences between financial systems | Reliable transaction reconciliation |
| Repeated pipeline execution | Idempotent processing |
| Partial database writes | Transactional loading and rollback |
| Pipeline failures | Retry and recovery mechanisms |
| Limited execution visibility | Pipeline and task observability |

DataLakeX addresses these challenges through a reproducible, batch-oriented financial data pipeline.

---

## 3. Solution Architecture

![DataLakeX Architecture Diagram](image.png)


DataLakeX uses a layered architecture with separate responsibilities for ingestion, transformation, reconciliation, analytics, warehousing, and operational monitoring.

### End-to-End Architecture

```mermaid
flowchart TB

    subgraph SOURCE["1. SOURCE SYSTEMS"]
        A["PaySim Transaction Dataset"]
        B["Simulated External Financial Feeds"]
    end

    subgraph BRONZE["2. BRONZE - RAW INGESTION"]
        C["CSV Ingestion Engine"]
        D["Chunk-Based Processing"]
        E["SHA-256 Source Verification"]
        F["Bronze Parquet Storage"]
        G["Batch Manifest"]

        C --> D
        D --> E
        D --> F
        F --> G
    end

    subgraph SILVER["3. SILVER - DATA QUALITY"]
        H["Schema Validation"]
        I["Data Standardization"]
        J["Business Rule Validation"]
        K["Validated Silver Records"]
        L["Quarantine Records"]

        H --> I
        I --> J
        J -->|Valid| K
        J -->|Invalid| L
    end

    subgraph GOLD["4. GOLD - FINANCIAL RECONCILIATION"]
        M["External Feed Generation"]
        N["Transaction Matching Engine"]
        O["Reconciliation Classification"]
        P["Gold Parquet + Manifest"]

        M --> N
        N --> O
        O --> P
    end

    subgraph WAREHOUSE["5. ANALYTICS AND WAREHOUSE"]
        Q["Reconciliation Analytics"]
        R["Analytics Output"]
        S["PostgreSQL Staging"]
        T["Batch and Record Validation"]
        U["Dimensional Warehouse"]
        W["Analytical SQL Views"]

        Q --> R
        S --> T
        T --> U
        U --> W
    end

    subgraph OPS["6. ORCHESTRATION AND OBSERVABILITY"]
        V["Apache Airflow DAG"]
        X["Task Retries and Recovery"]
        Y["DAG and Task Callbacks"]
        Z["PostgreSQL Ops Schema"]
        AA["Monitoring Views"]

        V --> X
        V --> Y
        Y --> Z
        Z --> AA
    end

    A --> C
    K --> M
    K --> N
    B --> M
    P --> Q
    P --> S

    V -. Orchestrates .-> C
    V -. Orchestrates .-> H
    V -. Orchestrates .-> M
    V -. Orchestrates .-> N
    V -. Orchestrates .-> Q
    V -. Orchestrates .-> S
```

### Architecture Explanation

**Source layer**

The pipeline begins with the PaySim financial transaction dataset. Additional external financial-system records are generated using a deterministic synthetic feed generator.

**Bronze layer**

Raw CSV data is ingested in chunks, source integrity is verified using SHA-256, and records are stored in Parquet format with batch metadata.

**Silver layer**

Records are validated, standardized, and checked against business rules. Valid records continue through the pipeline, while invalid records are separated for quarantine.

**Gold layer**

Validated transactions are reconciled against simulated external financial feeds. The matching engine classifies reconciliation outcomes and generates Gold Parquet data with a manifest.

**Analytics and warehouse layer**

Reconciliation analytics are generated from Gold data. Separately, Gold records are loaded into PostgreSQL staging, validated, and inserted into dimensional warehouse tables. Analytics must complete before the warehouse-loading task starts.

**Orchestration and observability layer**

Apache Airflow coordinates the pipeline, manages retries, and invokes execution callbacks. Pipeline and task execution metadata is persisted in PostgreSQL operational tables and exposed through monitoring views.

---

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Core data engineering implementation |
| Pandas | Data transformation and processing |
| NumPy | Numerical operations |
| Apache Parquet | Columnar analytical data storage |
| PyArrow | Parquet reading and writing |
| DuckDB | Analytical data querying |
| Apache Airflow 3.4.0 | Workflow orchestration |
| Airflow LocalExecutor | Local task execution |
| PostgreSQL 16 | Dimensional warehouse and operational metadata |
| Psycopg | PostgreSQL connectivity |
| SQLAlchemy | Database interaction |
| Docker | Containerized environment |
| Docker Compose | Local service orchestration |
| Pytest | Automated testing |
| Ruff | Python linting |

The application code uses Python 3.11. The custom Airflow image runs Airflow 3.4.0 on Python 3.12.

---

## 5. Data Pipeline Implementation

The financial data pipeline consists of six Airflow tasks.

### Airflow Pipeline Flow

```mermaid
flowchart TD
    A["bronze_ingestion"] --> B["silver_transformation"]
    B --> C["generate_feeds"]
    C --> D["gold_reconciliation"]
    D --> E["reconciliation_analytics"]
    D --> F["warehouse_loading"]
    E --> F
```

### Task Responsibilities

| Task | Responsibility |
|---|---|
| `bronze_ingestion` | Reads raw CSV data in chunks, verifies source integrity, and writes Bronze Parquet output |
| `silver_transformation` | Validates, standardizes, and transforms Bronze records |
| `generate_feeds` | Generates deterministic simulated external financial feeds |
| `gold_reconciliation` | Matches transactions and classifies reconciliation outcomes |
| `reconciliation_analytics` | Generates analytics datasets from Gold reconciliation output |
| `warehouse_loading` | Validates and loads Gold records into PostgreSQL warehouse tables |

### Pipeline Execution Characteristics

- Dependency-based task execution.
- Configured task retries and retry delays.
- Batch-oriented data processing.
- Manifest-based processing metadata.
- Deterministic synthetic feed generation.
- Separate analytics and warehouse-loading operations.
- Operational callbacks for pipeline and task status tracking.

---

## 6. Data Storage Architecture

DataLakeX separates raw data, validated data, reconciliation outputs, and warehouse records.

### Data Lake Layers

| Layer | Storage format | Responsibility |
|---|---|---|
| Bronze | Parquet | Raw ingested transaction records |
| Silver | Parquet | Validated and standardized records |
| Gold | Parquet | Reconciled financial transaction records |
| Analytics | Parquet | Reconciliation analytics outputs |
| Warehouse | PostgreSQL | Dimensional and analytical tables |

### PostgreSQL Warehouse

The dimensional warehouse contains:

**Dimension tables**

- `warehouse.dim_reconciliation_status`
- `warehouse.dim_transaction_type`
- `warehouse.dim_source_system`
- `warehouse.dim_batch`

**Fact table**

- `warehouse.fact_reconciliation`

**Analytical views**

- `warehouse.vw_reconciliation_status_summary`
- `warehouse.vw_transaction_type_summary`
- `warehouse.vw_settlement_delay_summary`

The fact table stores reconciliation records using dimension keys and batch metadata.

### Batch Metadata

Each processing batch maintains metadata such as:

- Source batch identifier.
- Source file checksum.
- Source layer.
- Processing run identifier.
- Processing rule version.
- Record counts.
- Output information.

This supports traceability and validation across pipeline stages.

---

## 7. Data Quality and Reliability Engineering

DataLakeX incorporates data quality and reliability controls throughout the pipeline.

### Data Quality

- Required-column and schema validation.
- Record standardization.
- Business-rule validation.
- Invalid-record separation.
- Source checksum verification.
- Manifest and record-count validation.

### Warehouse Reliability

The warehouse loader implements:

- Gold manifest verification.
- Parquet checksum verification.
- Required-column validation.
- Analytics manifest validation.
- Batch registration.
- Chunked staging and loading.
- Transactional safeguards.
- Idempotent loading.
- Rollback on failed operations.

### Failure Recovery

Airflow tasks are configured with retries and retry delays.

The warehouse-loading process uses transactional operations to prevent incomplete database writes from being treated as successful loads.

These controls help make pipeline execution repeatable and recoverable.

---

## 8. Pipeline Observability

DataLakeX includes a PostgreSQL-based operational observability layer.

Pipeline and task callbacks capture execution events and persist their metadata.

### Operational Metadata

**Pipeline runs**

The `ops.pipeline_runs` table tracks pipeline execution information, including DAG identity, run identity, status, and execution timestamps.

**Task runs**

The `ops.task_runs` table records task-level execution information, including task identity, attempt number, status, and execution timestamps.

Task attempts are identified using:

`(dag_id, run_id, task_id, map_index, try_number)`

### Operational Views

| View | Purpose |
|---|---|
| `ops.vw_pipeline_run_summary` | Pipeline execution summary |
| `ops.vw_task_attempt_summary` | Task attempt summary |
| `ops.vw_task_run_history` | Task execution history |

### Observability Lifecycle

```mermaid
flowchart TD
    A["Airflow DAG Execution"] --> B["Task Execution"]
    B --> C{"Execution Result"}
    C -->|Success| D["Persist SUCCESS"]
    C -->|Failure| E["Persist FAILED"]
    C -->|Retry| F["Persist UP_FOR_RETRY"]
    F --> B
    D --> G["PostgreSQL Ops Tables"]
    E --> G
    G --> H["Operational Monitoring Views"]
```

Callback persistence errors are logged and handled so that an observability write failure does not intentionally interrupt the main pipeline task.

---

## 9. Project Structure

```text
DataLakeX/
│
├── config/
│
├── data/
│   ├── raw/
│   ├── processed/
│   ├── samples/
│   └── quarantine/
│
├── infrastructure/
│   ├── docker/
│   │   └── docker-compose.yml
│   ├── airflow/
│   │   └── config/
│   └── sql/
│       └── init/
│           └── 01_create_airflow_database.sql
│
├── orchestration/
│   └── dags/
│       └── datalakex_financial_pipeline.py
│
├── sql/
│   ├── staging/
│   ├── warehouse/
│   │   ├── 001_create_warehouse_schema.sql
│   │   ├── 002_seed_dimensions.sql
│   │   ├── 003_create_fact_reconciliation.sql
│   │   ├── 004_register_reconciliation_batch_legacy.sql
│   │   ├── 005_create_analytics_views.sql
│   │   ├── 006_grant_application_permissions.sql
│   │   ├── 007_create_ops_schema.sql
│   │   └── 008_create_ops_views.sql
│   └── analytics/
│
├── src/
│   └── datalakex/
│       ├── analytics/
│       │   └── reconciliation_analytics.py
│       ├── ingestion/
│       │   ├── csv_ingestion.py
│       │   └── synthetic_feed_generator.py
│       ├── processing/
│       │   ├── reconciliation_engine.py
│       │   ├── reconciliation.py
│       │   └── silver_transformation.py
│       ├── quality/
│       │   └── observability.py
│       └── storage/
│           ├── postgres.py
│           └── warehouse_loader.py
│
├── tests/
│   ├── unit/
│   └── integration/
│
├── scripts/
├── requirements.txt
├── pyproject.toml
├── .env.example
├── .gitignore
└── README.md
```

Large raw and processed datasets, local credentials, generated files, and runtime artifacts are excluded from Git.

---

## 10. Verified Project Results

The following results were observed during local execution and validation.

| Metric | Verified result |
|---|---:|
| Silver records processed | 6,362,620 |
| Gold reconciliation records | 2,684,404 |
| Warehouse fact records | 2,684,404 |
| Unique source-record/batch combinations | 2,684,404 |
| Duplicate fact records | 0 |
| Automated tests passed | 84 |
| Airflow pipeline tasks | 6 |
| Operational monitoring views | 3 |

### Warehouse Integrity Verification

The warehouse validation confirmed:

- 2,684,404 fact records.
- 2,684,404 unique source-record and batch combinations.
- Zero duplicate source-record/batch combinations.

### Test Verification

The automated regression suite completed with:

`84 passed`

The integration suite was executed against the isolated `datalakex_test` database.

**Measurement note:** These are verified local project execution results, not a cloud-scale performance benchmark or a claim of production financial-system deployment.

---

## 11. Local Setup

### Prerequisites

Install the following:

- Python 3.11
- Docker Desktop
- Docker Compose
- Git
- PaySim transaction dataset

### Step 1: Clone the Repository

After publishing the repository to GitHub, clone it using your actual repository URL:

```bash
git clone YOUR_REPOSITORY_URL
cd DataLakeX
```

### Step 2: Create the Python Environment

```bash
python3.11 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r requirements.txt
pip install -e .
```

### Step 3: Configure Environment Variables

Create a local `.env` file using `.env.example` as a reference.

Required variables:

```dotenv
POSTGRES_PASSWORD=your_bootstrap_password
POSTGRES_APP_PASSWORD=your_application_password
AIRFLOW_DB_PASSWORD=your_airflow_database_password
AIRFLOW_FERNET_KEY=your_fernet_key
AIRFLOW_API_AUTH_JWT_SECRET=your_jwt_secret
```

Use unique, securely generated values for local deployment. Never commit `.env` or expose its contents.

### Step 4: Add the PaySim Dataset

Place the downloaded PaySim CSV at:

```text
data/raw/paysim/PS_20174392719_1491204439457_log.csv
```

The dataset is not included in the Git repository.

### Step 5: Build the Airflow Image

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  build
```

### Step 6: Start PostgreSQL

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  up -d postgres
```

On a fresh PostgreSQL volume, the initialization script creates the restricted application and Airflow database roles and the separate Airflow metadata database.

Initialization scripts do not automatically run again when an existing PostgreSQL data volume is reused.

### Step 7: Initialize Airflow

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  run --rm airflow-init
```

### Step 8: Start Airflow Services

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  up -d airflow-apiserver airflow-scheduler airflow-dag-processor
```

### Step 9: Initialize the Warehouse and Operational Schemas

Run the SQL files in the following order against the `datalakex_warehouse` database:

1. `001_create_warehouse_schema.sql`
2. `002_seed_dimensions.sql`
3. `003_create_fact_reconciliation.sql`
4. `005_create_analytics_views.sql`
5. `006_grant_application_permissions.sql`
6. `007_create_ops_schema.sql`
7. `008_create_ops_views.sql`

The legacy script `004_register_reconciliation_batch_legacy.sql` is not part of the current initialization sequence.

Example command for executing an individual SQL file:

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  exec -T postgres \
  psql -U datalakex -d datalakex_warehouse \
  < sql/warehouse/001_create_warehouse_schema.sql
```

Repeat for the remaining SQL files in the specified order.

---

## 12. Running the Pipeline

### Open the Airflow Interface

Navigate to:

```text
http://localhost:8080
```

Use the locally configured Airflow credentials.

The simple-auth configuration generates local credentials during initialization. Do not publish the generated password file.

### Verify the DAG

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  exec airflow-scheduler airflow dags list
```

### View DAG Runs

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml \
  exec airflow-scheduler \
  airflow dags list-runs -d datalakex_financial_pipeline
```

### Trigger Execution

Open the Airflow interface, locate:

`datalakex_financial_pipeline`

Enable the DAG and trigger a run.

Monitor task execution and retry behavior through the Airflow interface.

---

## 13. Testing and Code Quality

### Run Unit Tests

```bash
pytest tests/unit -v
```

### Run the Full Test Suite Including Integration Tests

```bash
DATALAKEX_RUN_INTEGRATION=1 pytest tests -v
```

Integration tests use the isolated `datalakex_test` database.

### Run Ruff

```bash
ruff check src/datalakex tests orchestration/dags
```

### Compile Python Modules

```bash
python -m compileall -q src/datalakex orchestration/dags
```

### Validate Docker Compose Configuration

```bash
docker compose --env-file .env \
  -f infrastructure/docker/docker-compose.yml config -q
```

---

## 14. Engineering Decisions

### Why Bronze–Silver–Gold?

Separating raw, validated, and reconciled data makes processing easier to trace, test, and maintain.

### Why Parquet?

Parquet provides columnar storage suitable for analytical workloads and efficient processing of large datasets.

### Why Chunk-Based Ingestion?

Chunk-based ingestion avoids loading the entire source CSV into memory at once.

### Why SHA-256 and Batch Manifests?

Checksums and manifests help verify source integrity and maintain processing traceability.

### Why PostgreSQL?

PostgreSQL provides relational storage, transactional operations, dimensional modeling, and SQL-based analytical access.

### Why Airflow?

Airflow provides dependency-based workflow orchestration, retries, execution history, and task-level monitoring.

### Why Idempotent Warehouse Loading?

Repeated pipeline execution should not create duplicate warehouse records. Idempotency and transactional safeguards help protect warehouse integrity.

### Why Local Infrastructure?

Docker Compose makes the complete project reproducible without requiring paid cloud infrastructure.

---

## 15. Future Improvements

Potential extensions include:

- Integrating cloud object storage such as Amazon S3.
- Adding a cloud-based data catalog.
- Implementing distributed processing for larger workloads.
- Adding schema evolution and data contract management.
- Introducing configurable data retention policies.
- Building a dashboard for pipeline and reconciliation metrics.
- Integrating additional real financial data sources.
- Adding cost and performance monitoring.

These are future improvements and are not represented as currently implemented features.

---

## 16. Project Summary

DataLakeX demonstrates an end-to-end financial data engineering workflow covering ingestion, transformation, reconciliation, analytics, warehouse loading, and operational observability.

It brings together:

- Large-scale batch data processing.
- Bronze–Silver–Gold data architecture.
- Apache Airflow workflow orchestration.
- Parquet-based analytical storage.
- PostgreSQL dimensional warehousing.
- Data quality and reconciliation controls.
- Idempotent and transactional loading.
- Pipeline retries and recovery.
- PostgreSQL-based operational observability.
- Automated unit and integration testing.

The project is designed to demonstrate practical data engineering skills relevant to large-scale data platforms, financial data processing, and business data technologies.

### Core Skills Demonstrated

`Python` · `SQL` · `ETL` · `Data Engineering` · `Apache Airflow` · `PostgreSQL` · `Parquet` · `PyArrow` · `DuckDB` · `Data Warehousing` · `Data Quality` · `Data Reconciliation` · `Docker` · `Pytest` · `Pipeline Observability`
