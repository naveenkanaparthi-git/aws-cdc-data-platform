# Architecture Diagram

## System Architecture

```mermaid
graph TB
    subgraph "Source System"
        PG[(PostgreSQL<br/>Transactional DB)]
        CL[Change Log<br/>Table]
        PG -->|WAL Events| CL
    end

    subgraph "Ingestion Layer"
        CDC[CDC Capture Service<br/>Python]
        CL -->|Poll Change Logs| CDC
        CDC -->|Write Parquet| S3_RAW[S3 Raw Zone<br/>s3://raw/cdc/]
    end

    subgraph "Orchestration"
        AF[Apache Airflow<br/>Scheduler]
        DAG1[CDC Processing DAG]
        DAG2[Backfill DAG]
        AF --> DAG1
        AF --> DAG2
    end

    subgraph "Storage Layer"
        S3_RAW -->|Trigger| AF
        S3_CURATED[S3 Curated Zone<br/>s3://curated/]
    end

    subgraph "Transformation Layer"
        DBT[dbt Models]
        DAG1 -->|Run dbt| DBT
        DBT -->|Incremental Load| S3_CURATED
        DBT -->|SCD Type 2| RS
    end

    subgraph "Quality Layer"
        QC[Data Quality Checks]
        DAG1 -->|Validate| QC
        QC -->|Metrics| MONITOR[Monitoring]
    end

    subgraph "Analytics Layer"
        RS[(Amazon Redshift<br/>Data Warehouse)]
        S3_CURATED -->|COPY| RS
        RS -->|Query| BI[BI Tools]
    end

    style PG fill:#336791
    style S3_RAW fill:#FF9900
    style S3_CURATED fill:#FF9900
    style AF fill:#E43921
    style DBT fill:#FF694B
    style RS fill:#8C4FFF
```

## Data Flow Sequence

```mermaid
sequenceDiagram
    participant PG as PostgreSQL
    participant CDC as CDC Service
    participant S3R as S3 Raw
    participant AF as Airflow
    participant DBT as dbt
    participant S3C as S3 Curated
    participant RS as Redshift

    PG->>CDC: Change Events
    CDC->>S3R: Write Parquet (partitioned)
    S3R->>AF: Trigger DAG
    AF->>DBT: Run incremental models
    DBT->>S3R: Read raw data
    DBT->>S3C: Write transformed data
    DBT->>RS: Load SCD Type 2 tables
    RS->>RS: Query analytics
```

## S3 Partitioning Strategy

```
s3://raw-bucket/cdc/
├── year=2024/
│   ├── month=01/
│   │   ├── day=15/
│   │   │   ├── table=customers/
│   │   │   │   └── events_20240115_143022.parquet
│   │   │   ├── table=orders/
│   │   │   └── table=products/
│   │   └── day=16/
│   └── month=02/
└── year=2025/
```

## SCD Type 2 Implementation

```mermaid
graph LR
    subgraph "Source Event"
        E1[INSERT: id=1, name='John']
        E2[UPDATE: id=1, name='Johnny']
        E3[UPDATE: id=1, name='Jonathan']
    end

    subgraph "SCD Type 2 Table"
        R1[id=1, name='John', valid_from=2024-01-15, valid_to=2024-01-16, is_current=0]
        R2[id=1, name='Johnny', valid_from=2024-01-16, valid_to=2024-01-17, is_current=0]
        R3[id=1, name='Jonathan', valid_from=2024-01-17, valid_to=NULL, is_current=1]
    end

    E1 --> R1
    E2 --> R2
    E3 --> R3
```
