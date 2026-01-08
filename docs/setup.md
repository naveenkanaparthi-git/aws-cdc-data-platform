# Setup Guide

## Prerequisites

- Python 3.11+
- Docker & Docker Compose
- AWS CLI configured with appropriate credentials
- Terraform >= 1.5
- dbt-core and dbt-redshift
- PostgreSQL (for source simulation)

## Step 1: Clone and Setup

```bash
git clone <repository-url>
cd aws-cdc-data-platform
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

## Step 2: Configure Environment

1. Copy example configuration files:
```bash
cp config/config.yaml.example config/config.yaml
cp transformation/profiles.yml.example transformation/profiles.yml
cp infra/terraform/terraform.tfvars.example infra/terraform/terraform.tfvars
```

2. Update `config/config.yaml` with your AWS resources
3. Update `transformation/profiles.yml` with Redshift credentials
4. Update `infra/terraform/terraform.tfvars` with your settings

## Step 3: Deploy Infrastructure

```bash
cd infra/terraform
terraform init
terraform plan
terraform apply
```

Note the outputs:
- Raw S3 bucket name
- Curated S3 bucket name
- Redshift endpoint (if created)
- IAM role ARNs

## Step 4: Setup Source Database

If using local PostgreSQL:

```bash
# Install PostgreSQL (if not already installed)
# Create database
createdb postgres

# Set environment variables
export DB_HOST=localhost
export DB_PORT=5432
export DB_NAME=postgres
export DB_USER=postgres
export DB_PASSWORD=postgres
```

## Step 5: Install Python Dependencies

```bash
pip install -r ingestion/requirements.txt
pip install -r orchestration/requirements.txt
```

## Step 6: Generate Sample Data

```bash
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
export S3_RAW_BUCKET=your-raw-bucket-name

python ingestion/source_simulator.py
```

This will:
- Create tables in PostgreSQL
- Generate sample customers, products, and orders
- Simulate transactions and create change log entries

## Step 7: Run CDC Capture

```bash
export CDC_MODE=once  # or 'continuous'
export CDC_POLL_INTERVAL=60

python ingestion/cdc_capture.py
```

This will:
- Read unprocessed change log entries
- Write to S3 raw zone in partitioned format
- Mark entries as processed

## Step 8: Setup Airflow

```bash
cd orchestration
docker-compose up -d
```

Access Airflow UI at http://localhost:8080
- Username: airflow
- Password: airflow

## Step 9: Run dbt Transformations

```bash
cd transformation
dbt deps  # Install dbt packages if needed
dbt run
dbt test
```

## Step 10: Monitor Pipeline

1. Check Airflow UI for DAG runs
2. Monitor S3 buckets for new files
3. Query Redshift to verify data
4. Check CloudWatch logs for CDC capture service

## Troubleshooting

### CDC Capture not finding changes
- Verify PostgreSQL connection
- Check change_log table has unprocessed entries
- Verify AWS credentials and S3 bucket permissions

### dbt models failing
- Verify Redshift connection
- Check S3 data exists in raw zone
- Review dbt logs for specific errors

### Airflow DAGs not running
- Check Airflow scheduler is running
- Verify DAG files are in correct directory
- Check for syntax errors in DAG files

## Next Steps

- Configure data quality checks
- Set up monitoring and alerting
- Implement backfill strategies
- Add more tables to CDC capture
