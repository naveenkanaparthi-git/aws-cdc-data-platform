# Architecture Documentation

## Overview

This CDC data platform implements a modern ELT architecture for incremental data synchronization from transactional to analytical systems.

## Components

### 1. Source System (Simulated)

**PostgreSQL Database**
- Simulates a transactional database
- Contains source tables: customers, orders, products
- Change log table captures all DML operations
- Triggers automatically log changes

**Change Log Table**
- Stores INSERT, UPDATE, DELETE operations
- Includes old_data and new_data as JSONB
- Tracks change_timestamp and processed flag
- Indexed for efficient querying

### 2. CDC Ingestion Layer

**CDC Capture Service** (`cdc_capture.py`)
- Polls change_log table for unprocessed entries
- Transforms change events to Parquet format
- Writes to S3 raw zone with partitioning:
  - `s3://raw-bucket/cdc/year=YYYY/month=MM/day=DD/table=TABLE_NAME/`
- Idempotent processing (marks entries as processed)
- Handles batch processing for efficiency

**Key Features:**
- Configurable batch size
- Continuous or one-time execution modes
- Error handling and logging
- Schema evolution support

### 3. Storage Layer

**S3 Raw Zone**
- Landing area for CDC events
- Partitioned by date and table
- Parquet format for efficient querying
- Lifecycle policies for cost optimization

**S3 Curated Zone**
- Processed and transformed data
- Ready for analytics consumption
- Partitioned by business logic
- Optimized for query performance

### 4. Orchestration Layer

**Apache Airflow**
- Schedules and monitors pipeline execution
- Two main DAGs:
  - `cdc_pipeline`: Regular incremental processing
  - `cdc_backfill`: Historical data backfills

**Pipeline Flow:**
1. Check for new files in S3 raw zone
2. Trigger dbt transformations
3. Run data quality checks
4. Load to Redshift
5. Send notifications

### 5. Transformation Layer

**dbt Models**
- **Staging**: Parse JSON, extract fields, handle incremental loads
- **Intermediate**: Business logic transformations
- **Marts**: Final analytics-ready tables
  - Dimensions with SCD Type 2
  - Fact tables for metrics

**SCD Type 2 Implementation:**
- Tracks historical changes
- `valid_from` and `valid_to` timestamps
- `is_current` flag for latest version
- Enables point-in-time analysis

### 6. Analytics Layer

**Amazon Redshift**
- Data warehouse for analytics
- Loaded via COPY command from S3
- Partitioned and clustered for performance
- Supports BI tool connections

## Data Flow

### Incremental Processing

1. **Source**: PostgreSQL transactions generate change log entries
2. **Capture**: CDC service reads unprocessed entries (every 60s)
3. **Storage**: Events written to S3 raw zone (partitioned)
4. **Orchestration**: Airflow DAG triggers (every 15 minutes)
5. **Transformation**: dbt processes only new data (incremental)
6. **Quality**: Validation checks ensure data integrity
7. **Warehouse**: Processed data loaded to Redshift
8. **Analytics**: BI tools query Redshift for insights

### Backfill Process

1. Trigger backfill DAG with date range
2. Process historical data for each date
3. Run full refresh (not incremental)
4. Validate backfilled data
5. Update SCD Type 2 tables appropriately

## Partitioning Strategy

### S3 Raw Zone
```
s3://raw-bucket/cdc/
  year=2024/
    month=01/
      day=15/
        table=customers/
          events_20240115_143022.parquet
        table=orders/
        table=products/
```

### Redshift Tables
- Distribution keys: Customer ID, Order ID, Product ID
- Sort keys: Timestamp columns
- Partitioning: Date-based where applicable

## Data Quality

### Checks Implemented
1. **Schema Validation**: Column types and structure
2. **Null Checks**: Percentage thresholds
3. **Record Count**: Minimum record requirements
4. **Freshness**: Maximum age validation
5. **Referential Integrity**: Foreign key validation

### Monitoring
- dbt test results in Airflow
- CloudWatch logs for CDC service
- Data quality metrics dashboard (optional)

## Scalability Considerations

### Horizontal Scaling
- CDC capture can run multiple instances (idempotent)
- Airflow can scale workers
- Redshift can scale nodes

### Performance Optimization
- S3 partitioning reduces scan size
- Incremental dbt models process only deltas
- Redshift distribution and sort keys optimize queries
- Parquet format provides columnar storage

## Security

### IAM Roles
- CDC capture role: S3 write access to raw bucket
- Redshift role: S3 read access for COPY operations
- Least privilege principles

### Encryption
- S3 buckets: Server-side encryption (AES256)
- Redshift: Encryption at rest
- Network: VPC endpoints for S3 access

### Access Control
- Environment-based configurations
- Secrets management via environment variables
- No hardcoded credentials

## Cost Optimization

### S3 Lifecycle Policies
- Transition to IA after 30 days
- Transition to Glacier after 90 days
- Expire old versions after 365 days

### Redshift
- Use appropriate node types
- Pause cluster when not in use (dev/staging)
- Query optimization and materialized views

### Compute
- Batch processing reduces API calls
- Incremental processing minimizes data scanned
- Efficient partitioning reduces storage costs

## Monitoring & Observability

### Logging
- CDC capture: CloudWatch Logs
- Airflow: Built-in logging
- dbt: Console and file logs

### Metrics
- Change events processed per hour
- Pipeline execution time
- Data quality pass rates
- S3 object counts and sizes

### Alerts
- Pipeline failures
- Data quality issues
- Freshness violations
- Resource utilization

## Disaster Recovery

### Backup Strategy
- S3 versioning enabled
- Redshift automated snapshots
- Terraform state in S3 backend

### Recovery Procedures
- Replay change logs from source
- Restore from Redshift snapshots
- Rebuild from S3 raw zone

## Future Enhancements

1. **Streaming**: Real-time processing with Kinesis
2. **Data Catalog**: AWS Glue for metadata management
3. **Data Quality**: Great Expectations integration
4. **Monitoring**: Datadog/New Relic integration
5. **ML Features**: Feature store for ML pipelines
