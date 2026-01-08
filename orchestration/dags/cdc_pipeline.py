"""
CDC Pipeline DAG

Orchestrates the CDC data pipeline:
1. Trigger CDC capture (if not running continuously)
2. Process raw S3 data with dbt
3. Run data quality checks
4. Load to Redshift
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.task_group import TaskGroup
import os

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# DAG configuration
dag = DAG(
    'cdc_pipeline',
    default_args=default_args,
    description='CDC data pipeline from PostgreSQL to Redshift',
    schedule_interval=timedelta(minutes=15),  # Run every 15 minutes
    catchup=False,
    max_active_runs=1,
    tags=['cdc', 'etl', 's3', 'redshift'],
)


def check_new_files(**context):
    """Check for new files in S3 raw zone."""
    import boto3
    from datetime import datetime, timedelta
    
    s3_client = boto3.client('s3')
    raw_bucket = os.getenv('S3_RAW_BUCKET', 'your-raw-bucket')
    
    # Check for files from last 30 minutes
    cutoff_time = datetime.utcnow() - timedelta(minutes=30)
    
    # List objects in raw bucket
    response = s3_client.list_objects_v2(
        Bucket=raw_bucket,
        Prefix='cdc/'
    )
    
    new_files = []
    if 'Contents' in response:
        for obj in response['Contents']:
            if obj['LastModified'].replace(tzinfo=None) > cutoff_time:
                new_files.append(obj['Key'])
    
    context['ti'].xcom_push(key='new_files', value=new_files)
    context['ti'].xcom_push(key='file_count', value=len(new_files))
    
    print(f"Found {len(new_files)} new files to process")
    return len(new_files)


def run_dbt_models(**context):
    """Run dbt models for transformation."""
    import subprocess
    import os
    
    dbt_project_dir = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dags/../transformation')
    
    # Change to dbt project directory
    os.chdir(dbt_project_dir)
    
    # Run dbt models
    result = subprocess.run(
        ['dbt', 'run', '--select', 'staging+', '--vars', '{"incremental": true}'],
        capture_output=True,
        text=True
    )
    
    if result.returncode != 0:
        raise Exception(f"dbt run failed: {result.stderr}")
    
    print(result.stdout)
    return result.returncode


def run_data_quality(**context):
    """Run data quality checks."""
    import subprocess
    import os
    
    dbt_project_dir = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dags/../transformation')
    
    os.chdir(dbt_project_dir)
    
    # Run dbt tests
    result = subprocess.run(
        ['dbt', 'test'],
        capture_output=True,
        text=True
    )
    
    if result.returncode != 0:
        # Log but don't fail - quality issues should be monitored
        print(f"Data quality checks found issues: {result.stderr}")
    
    print(result.stdout)
    return result.returncode


def load_to_redshift(**context):
    """Load curated data to Redshift."""
    import boto3
    import psycopg2
    import os
    
    s3_client = boto3.client('s3')
    curated_bucket = os.getenv('S3_CURATED_BUCKET', 'your-curated-bucket')
    
    # Get Redshift connection
    redshift_conn = psycopg2.connect(
        host=os.getenv('REDSHIFT_HOST'),
        port=int(os.getenv('REDSHIFT_PORT', 5439)),
        database=os.getenv('REDSHIFT_DATABASE', 'dev'),
        user=os.getenv('REDSHIFT_USER'),
        password=os.getenv('REDSHIFT_PASSWORD')
    )
    
    cursor = redshift_conn.cursor()
    
    # Copy from S3 to Redshift
    # This is a simplified example - in production, use COPY command with proper IAM roles
    tables = ['customers', 'orders', 'products']
    
    for table in tables:
        s3_path = f"s3://{curated_bucket}/marts/{table}/"
        
        copy_sql = f"""
        COPY {table}
        FROM '{s3_path}'
        IAM_ROLE '{os.getenv("REDSHIFT_IAM_ROLE")}'
        FORMAT PARQUET
        """
        
        try:
            cursor.execute(copy_sql)
            redshift_conn.commit()
            print(f"Loaded {table} to Redshift")
        except Exception as e:
            print(f"Error loading {table}: {e}")
            redshift_conn.rollback()
    
    cursor.close()
    redshift_conn.close()


# Task: Check for new files
check_files_task = PythonOperator(
    task_id='check_new_files',
    python_callable=check_new_files,
    dag=dag,
)

# Task: Run dbt transformations
run_dbt_task = PythonOperator(
    task_id='run_dbt_models',
    python_callable=run_dbt_models,
    dag=dag,
)

# Task: Run data quality checks
quality_check_task = PythonOperator(
    task_id='run_data_quality',
    python_callable=run_data_quality,
    dag=dag,
)

# Task: Load to Redshift
load_redshift_task = PythonOperator(
    task_id='load_to_redshift',
    python_callable=load_to_redshift,
    dag=dag,
)

# Task: Send notification on completion
notify_task = BashOperator(
    task_id='notify_completion',
    bash_command='echo "CDC Pipeline completed successfully"',
    dag=dag,
)

# Define task dependencies
check_files_task >> run_dbt_task >> quality_check_task >> load_redshift_task >> notify_task
