# Data Samples

This directory contains sample data files for testing and development.

## Sample Parquet Files

Example CDC event files in Parquet format that match the expected structure:

- `cdc_events_sample.parquet`: Sample change log events
- `customers_sample.parquet`: Sample customer data
- `orders_sample.parquet`: Sample order data

## Generating Sample Data

Run the source simulator to generate sample data:

```bash
python ingestion/source_simulator.py
```

This will create change log entries in PostgreSQL that can be captured by the CDC service.

## Data Structure

### CDC Events Schema
- `change_log_id`: Unique identifier
- `table_name`: Source table name
- `operation`: INSERT, UPDATE, or DELETE
- `record_id`: ID of the affected record
- `old_data`: Previous state (JSON)
- `new_data`: New state (JSON)
- `change_timestamp`: When the change occurred
- `captured_at`: When the change was captured
- `source`: Source system identifier
