"""
CDC Capture Service

Reads change log events from PostgreSQL and writes to S3 in a partitioned format.
Simulates AWS DMS or Debezium-style CDC capture.
"""

import os
import json
import time
import boto3
import pandas as pd
from datetime import datetime
from typing import List, Dict, Optional
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
import logging
from pathlib import Path

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CDCCapture:
    """Captures change data and writes to S3."""
    
    def __init__(self, db_config: Dict, s3_config: Dict):
        self.db_config = db_config
        self.s3_config = s3_config
        self.s3_client = boto3.client(
            's3',
            aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
            aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
            region_name=s3_config.get('region', 'us-east-1')
        )
        self.raw_bucket = s3_config['raw_bucket']
        self.batch_size = s3_config.get('batch_size', 1000)
        self.conn = None
        self.cursor = None
        
    def connect_db(self):
        """Establish database connection."""
        self.conn = psycopg2.connect(
            host=self.db_config.get('host', 'localhost'),
            port=self.db_config.get('port', 5432),
            database=self.db_config.get('database', 'postgres'),
            user=self.db_config.get('user', 'postgres'),
            password=self.db_config.get('password', 'postgres')
        )
        self.cursor = self.conn.cursor(cursor_factory=RealDictCursor)
        logger.info("Database connection established")
        
    def get_unprocessed_changes(self, limit: Optional[int] = None) -> List[Dict]:
        """Retrieve unprocessed change log entries."""
        limit = limit or self.batch_size
        self.cursor.execute("""
            SELECT 
                id,
                table_name,
                operation,
                record_id,
                old_data,
                new_data,
                change_timestamp,
                processed
            FROM change_log
            WHERE processed = FALSE
            ORDER BY change_timestamp ASC, id ASC
            LIMIT %s
        """, (limit,))
        return self.cursor.fetchall()
        
    def transform_to_dataframe(self, changes: List[Dict]) -> pd.DataFrame:
        """Transform change log entries to DataFrame."""
        records = []
        for change in changes:
            record = {
                'change_log_id': change['id'],
                'table_name': change['table_name'],
                'operation': change['operation'],
                'record_id': change['record_id'],
                'old_data': json.dumps(change['old_data']) if change['old_data'] else None,
                'new_data': json.dumps(change['new_data']) if change['new_data'] else None,
                'change_timestamp': change['change_timestamp'].isoformat() if change['change_timestamp'] else None,
                'captured_at': datetime.utcnow().isoformat(),
                'source': 'postgresql_cdc'
            }
            records.append(record)
        
        df = pd.DataFrame(records)
        return df
        
    def write_to_s3(self, df: pd.DataFrame, table_name: str, timestamp: datetime):
        """Write DataFrame to S3 in partitioned format."""
        if df.empty:
            logger.warning(f"No data to write for table {table_name}")
            return None
            
        # Partition by year/month/day/table
        year = timestamp.year
        month = f"{timestamp.month:02d}"
        day = f"{timestamp.day:02d}"
        
        # Generate unique filename
        file_timestamp = timestamp.strftime("%Y%m%d_%H%M%S")
        filename = f"events_{file_timestamp}.parquet"
        
        s3_key = f"cdc/year={year}/month={month}/day={day}/table={table_name}/{filename}"
        
        # Convert DataFrame to Parquet in memory
        parquet_buffer = df.to_parquet(index=False, engine='pyarrow')
        
        # Upload to S3
        self.s3_client.put_object(
            Bucket=self.raw_bucket,
            Key=s3_key,
            Body=parquet_buffer,
            ContentType='application/parquet'
        )
        
        logger.info(f"Written {len(df)} records to s3://{self.raw_bucket}/{s3_key}")
        return s3_key
        
    def mark_processed(self, change_ids: List[int]):
        """Mark change log entries as processed (idempotent)."""
        if not change_ids:
            return
            
        self.cursor.execute("""
            UPDATE change_log
            SET processed = TRUE
            WHERE id = ANY(%s) AND processed = FALSE
        """, (change_ids,))
        self.conn.commit()
        logger.info(f"Marked {self.cursor.rowcount} change log entries as processed")
        
    def process_batch(self) -> Dict[str, int]:
        """Process a batch of change events."""
        changes = self.get_unprocessed_changes()
        
        if not changes:
            logger.info("No unprocessed changes found")
            return {'processed': 0, 'files_written': 0}
            
        # Group by table for partitioning
        by_table = {}
        for change in changes:
            table = change['table_name']
            if table not in by_table:
                by_table[table] = []
            by_table[table].append(change)
            
        files_written = 0
        change_ids = []
        
        # Process each table separately
        for table_name, table_changes in by_table.items():
            df = self.transform_to_dataframe(table_changes)
            
            # Use the earliest timestamp from the batch
            timestamp = min(
                c['change_timestamp'] for c in table_changes 
                if c['change_timestamp']
            )
            
            s3_key = self.write_to_s3(df, table_name, timestamp)
            if s3_key:
                files_written += 1
                change_ids.extend([c['id'] for c in table_changes])
        
        # Mark as processed
        if change_ids:
            self.mark_processed(change_ids)
            
        return {
            'processed': len(changes),
            'files_written': files_written
        }
        
    def run_continuous(self, poll_interval: int = 60):
        """Run continuous CDC capture."""
        logger.info(f"Starting continuous CDC capture (poll interval: {poll_interval}s)")
        
        try:
            while True:
                try:
                    stats = self.process_batch()
                    logger.info(f"Batch processed: {stats}")
                except Exception as e:
                    logger.error(f"Error processing batch: {e}", exc_info=True)
                    
                time.sleep(poll_interval)
                
        except KeyboardInterrupt:
            logger.info("CDC capture stopped by user")
        finally:
            self.close()
            
    def close(self):
        """Close connections."""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
        logger.info("Connections closed")


def main():
    """Main execution function."""
    import time
    
    db_config = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', 5432)),
        'database': os.getenv('DB_NAME', 'postgres'),
        'user': os.getenv('DB_USER', 'postgres'),
        'password': os.getenv('DB_PASSWORD', 'postgres')
    }
    
    s3_config = {
        'raw_bucket': os.getenv('S3_RAW_BUCKET', 'your-raw-bucket'),
        'region': os.getenv('AWS_REGION', 'us-east-1'),
        'batch_size': int(os.getenv('CDC_BATCH_SIZE', '1000'))
    }
    
    capture = CDCCapture(db_config, s3_config)
    
    try:
        capture.connect_db()
        
        # Run once or continuously
        mode = os.getenv('CDC_MODE', 'once')  # 'once' or 'continuous'
        
        if mode == 'continuous':
            poll_interval = int(os.getenv('CDC_POLL_INTERVAL', '60'))
            capture.run_continuous(poll_interval)
        else:
            stats = capture.process_batch()
            logger.info(f"Processing complete: {stats}")
            
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
    finally:
        capture.close()


if __name__ == '__main__':
    main()
