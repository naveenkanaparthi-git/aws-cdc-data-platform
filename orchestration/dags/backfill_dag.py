"""
Backfill DAG

Handles historical data backfills for CDC pipeline.
Supports date range backfills and full table refreshes.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import os

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=10),
    'start_date': days_ago(1),
}

dag = DAG(
    'cdc_backfill',
    default_args=default_args,
    description='Backfill historical CDC data',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
    max_active_runs=1,
    tags=['cdc', 'backfill'],
)


def backfill_date_range(**context):
    """Backfill data for a specific date range."""
    import boto3
    from datetime import datetime
    import subprocess
    
    # Get date range from DAG run config
    dag_run = context.get('dag_run')
    conf = dag_run.conf if dag_run else {}
    
    start_date = conf.get('start_date', '2024-01-01')
    end_date = conf.get('end_date', datetime.now().strftime('%Y-%m-%d'))
    table = conf.get('table', 'all')
    
    print(f"Backfilling {table} from {start_date} to {end_date}")
    
    # Process each date in range
    start = datetime.strptime(start_date, '%Y-%m-%d')
    end = datetime.strptime(end_date, '%Y-%m-%d')
    current = start
    
    dbt_project_dir = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dags/../transformation')
    
    while current <= end:
        date_str = current.strftime('%Y-%m-%d')
        print(f"Processing date: {date_str}")
        
        # Run dbt with specific date
        os.chdir(dbt_project_dir)
        result = subprocess.run(
            [
                'dbt', 'run',
                '--select', f'staging+',
                '--vars', f'{{"backfill_date": "{date_str}", "incremental": false}}'
            ],
            capture_output=True,
            text=True
        )
        
        if result.returncode != 0:
            raise Exception(f"Backfill failed for {date_str}: {result.stderr}")
        
        current += timedelta(days=1)
    
    return f"Backfill complete for {start_date} to {end_date}"


def validate_backfill(**context):
    """Validate backfilled data."""
    import subprocess
    import os
    
    dbt_project_dir = os.getenv('DBT_PROJECT_DIR', '/opt/airflow/dags/../transformation')
    os.chdir(dbt_project_dir)
    
    result = subprocess.run(
        ['dbt', 'test', '--select', 'marts'],
        capture_output=True,
        text=True
    )
    
    if result.returncode != 0:
        print(f"Validation issues found: {result.stderr}")
        # Don't fail - log for review
    
    print(result.stdout)
    return result.returncode


backfill_task = PythonOperator(
    task_id='backfill_date_range',
    python_callable=backfill_date_range,
    dag=dag,
)

validate_task = PythonOperator(
    task_id='validate_backfill',
    python_callable=validate_backfill,
    dag=dag,
)

backfill_task >> validate_task
