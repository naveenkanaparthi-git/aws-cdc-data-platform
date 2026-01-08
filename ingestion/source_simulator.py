"""
PostgreSQL Change Log Simulator

Simulates a transactional database with change log events.
This mimics the behavior of PostgreSQL WAL or a CDC-enabled database.
"""

import random
import time
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import psycopg2
from psycopg2.extras import RealDictCursor
import os
from dotenv import load_dotenv

load_dotenv()


class ChangeLogSimulator:
    """Simulates PostgreSQL change log events for CDC testing."""
    
    def __init__(self, db_config: Dict):
        self.db_config = db_config
        self.conn = None
        self.cursor = None
        
    def connect(self):
        """Establish database connection."""
        self.conn = psycopg2.connect(
            host=self.db_config.get('host', 'localhost'),
            port=self.db_config.get('port', 5432),
            database=self.db_config.get('database', 'postgres'),
            user=self.db_config.get('user', 'postgres'),
            password=self.db_config.get('password', 'postgres')
        )
        self.cursor = self.conn.cursor(cursor_factory=RealDictCursor)
        
    def create_schema(self):
        """Create tables and change log infrastructure."""
        # Create source tables
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                email VARCHAR(255) UNIQUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS products (
                id SERIAL PRIMARY KEY,
                name VARCHAR(255) NOT NULL,
                price DECIMAL(10, 2),
                category VARCHAR(100),
                stock_quantity INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                id SERIAL PRIMARY KEY,
                customer_id INTEGER REFERENCES customers(id),
                product_id INTEGER REFERENCES products(id),
                quantity INTEGER NOT NULL,
                total_amount DECIMAL(10, 2),
                order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status VARCHAR(50) DEFAULT 'pending',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)
        
        # Create change log table (simulates WAL or CDC log)
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS change_log (
                id BIGSERIAL PRIMARY KEY,
                table_name VARCHAR(100) NOT NULL,
                operation VARCHAR(10) NOT NULL, -- INSERT, UPDATE, DELETE
                record_id INTEGER NOT NULL,
                old_data JSONB,
                new_data JSONB,
                change_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed BOOLEAN DEFAULT FALSE
            );
            
            CREATE INDEX IF NOT EXISTS idx_change_log_processed 
            ON change_log(processed, change_timestamp);
            
            CREATE INDEX IF NOT EXISTS idx_change_log_table 
            ON change_log(table_name, change_timestamp);
        """)
        
        # Create trigger function to capture changes
        self.cursor.execute("""
            CREATE OR REPLACE FUNCTION capture_change()
            RETURNS TRIGGER AS $$
            BEGIN
                IF TG_OP = 'INSERT' THEN
                    INSERT INTO change_log (table_name, operation, record_id, new_data)
                    VALUES (TG_TABLE_NAME, 'INSERT', NEW.id, row_to_json(NEW));
                    RETURN NEW;
                ELSIF TG_OP = 'UPDATE' THEN
                    INSERT INTO change_log (table_name, operation, record_id, old_data, new_data)
                    VALUES (TG_TABLE_NAME, 'UPDATE', NEW.id, row_to_json(OLD), row_to_json(NEW));
                    RETURN NEW;
                ELSIF TG_OP = 'DELETE' THEN
                    INSERT INTO change_log (table_name, operation, record_id, old_data)
                    VALUES (TG_TABLE_NAME, 'DELETE', OLD.id, row_to_json(OLD));
                    RETURN OLD;
                END IF;
            END;
            $$ LANGUAGE plpgsql;
        """)
        
        # Create triggers for each table
        for table in ['customers', 'products', 'orders']:
            self.cursor.execute(f"""
                DROP TRIGGER IF EXISTS trigger_{table}_change ON {table};
                CREATE TRIGGER trigger_{table}_change
                AFTER INSERT OR UPDATE OR DELETE ON {table}
                FOR EACH ROW EXECUTE FUNCTION capture_change();
            """)
        
        self.conn.commit()
        print("Schema created successfully")
        
    def generate_customers(self, count: int = 10):
        """Generate sample customer data."""
        names = ['John', 'Jane', 'Bob', 'Alice', 'Charlie', 'Diana', 'Eve', 'Frank']
        domains = ['example.com', 'test.com', 'demo.org']
        
        for _ in range(count):
            name = f"{random.choice(names)} {random.choice(['Smith', 'Johnson', 'Williams', 'Brown'])}"
            email = f"{name.lower().replace(' ', '.')}@{random.choice(domains)}"
            
            self.cursor.execute("""
                INSERT INTO customers (name, email)
                VALUES (%s, %s)
                RETURNING id;
            """, (name, email))
            
        self.conn.commit()
        print(f"Generated {count} customers")
        
    def generate_products(self, count: int = 20):
        """Generate sample product data."""
        products = [
            ('Laptop', 'Electronics', 999.99),
            ('Mouse', 'Electronics', 29.99),
            ('Keyboard', 'Electronics', 79.99),
            ('Monitor', 'Electronics', 299.99),
            ('Desk Chair', 'Furniture', 199.99),
            ('Desk', 'Furniture', 399.99),
            ('Notebook', 'Office', 5.99),
            ('Pen Set', 'Office', 12.99),
        ]
        
        for _ in range(count):
            product = random.choice(products)
            name = f"{product[0]} {random.randint(1, 1000)}"
            category = product[1]
            price = product[2] * random.uniform(0.8, 1.2)
            stock = random.randint(0, 100)
            
            self.cursor.execute("""
                INSERT INTO products (name, category, price, stock_quantity)
                VALUES (%s, %s, %s, %s)
                RETURNING id;
            """, (name, category, price, stock))
            
        self.conn.commit()
        print(f"Generated {count} products")
        
    def simulate_transactions(self, duration_minutes: int = 60, events_per_minute: int = 10):
        """Simulate continuous transactions generating change events."""
        print(f"Starting transaction simulation for {duration_minutes} minutes...")
        start_time = time.time()
        end_time = start_time + (duration_minutes * 60)
        event_count = 0
        
        # Get existing IDs
        self.cursor.execute("SELECT id FROM customers")
        customer_ids = [row['id'] for row in self.cursor.fetchall()]
        
        self.cursor.execute("SELECT id FROM products")
        product_ids = [row['id'] for row in self.cursor.fetchall()]
        
        while time.time() < end_time:
            # Random operation
            operation = random.choices(
                ['insert', 'update', 'delete'],
                weights=[40, 50, 10]  # More updates than inserts/deletes
            )[0]
            
            try:
                if operation == 'insert' and customer_ids:
                    # Insert new order
                    customer_id = random.choice(customer_ids)
                    product_id = random.choice(product_ids) if product_ids else None
                    quantity = random.randint(1, 5)
                    
                    self.cursor.execute("SELECT price FROM products WHERE id = %s", (product_id,))
                    price_row = self.cursor.fetchone()
                    price = price_row['price'] if price_row else 0
                    total = price * quantity
                    
                    self.cursor.execute("""
                        INSERT INTO orders (customer_id, product_id, quantity, total_amount, status)
                        VALUES (%s, %s, %s, %s, %s)
                    """, (customer_id, product_id, quantity, total, random.choice(['pending', 'completed', 'shipped'])))
                    
                elif operation == 'update':
                    # Update existing record
                    table = random.choice(['customers', 'products', 'orders'])
                    self.cursor.execute(f"SELECT id FROM {table} ORDER BY RANDOM() LIMIT 1")
                    row = self.cursor.fetchone()
                    
                    if row:
                        if table == 'customers':
                            self.cursor.execute("""
                                UPDATE customers 
                                SET name = %s, updated_at = CURRENT_TIMESTAMP
                                WHERE id = %s
                            """, (f"Updated {random.randint(1000, 9999)}", row['id']))
                        elif table == 'products':
                            self.cursor.execute("""
                                UPDATE products 
                                SET price = %s, stock_quantity = %s, updated_at = CURRENT_TIMESTAMP
                                WHERE id = %s
                            """, (random.uniform(10, 1000), random.randint(0, 100), row['id']))
                        elif table == 'orders':
                            self.cursor.execute("""
                                UPDATE orders 
                                SET status = %s, updated_at = CURRENT_TIMESTAMP
                                WHERE id = %s
                            """, (random.choice(['pending', 'completed', 'shipped', 'cancelled']), row['id']))
                            
                elif operation == 'delete':
                    # Delete order (soft delete pattern - just update status)
                    self.cursor.execute("SELECT id FROM orders WHERE status != 'cancelled' ORDER BY RANDOM() LIMIT 1")
                    row = self.cursor.fetchone()
                    if row:
                        self.cursor.execute("""
                            UPDATE orders 
                            SET status = 'cancelled', updated_at = CURRENT_TIMESTAMP
                            WHERE id = %s
                        """, (row['id'],))
                
                self.conn.commit()
                event_count += 1
                
                # Sleep to control rate
                time.sleep(60 / events_per_minute)
                
            except Exception as e:
                print(f"Error in transaction: {e}")
                self.conn.rollback()
                time.sleep(1)
        
        print(f"Simulation complete. Generated {event_count} change events")
        
    def get_unprocessed_changes(self, limit: int = 1000) -> List[Dict]:
        """Retrieve unprocessed change log entries."""
        self.cursor.execute("""
            SELECT * FROM change_log
            WHERE processed = FALSE
            ORDER BY change_timestamp ASC
            LIMIT %s
        """, (limit,))
        return self.cursor.fetchall()
        
    def mark_processed(self, change_ids: List[int]):
        """Mark change log entries as processed."""
        if not change_ids:
            return
        self.cursor.execute("""
            UPDATE change_log
            SET processed = TRUE
            WHERE id = ANY(%s)
        """, (change_ids,))
        self.conn.commit()
        
    def close(self):
        """Close database connection."""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()


def main():
    """Main execution function."""
    db_config = {
        'host': os.getenv('DB_HOST', 'localhost'),
        'port': int(os.getenv('DB_PORT', 5432)),
        'database': os.getenv('DB_NAME', 'postgres'),
        'user': os.getenv('DB_USER', 'postgres'),
        'password': os.getenv('DB_PASSWORD', 'postgres')
    }
    
    simulator = ChangeLogSimulator(db_config)
    
    try:
        simulator.connect()
        simulator.create_schema()
        
        # Generate initial data
        simulator.generate_customers(50)
        simulator.generate_products(30)
        
        # Simulate transactions
        simulator.simulate_transactions(duration_minutes=5, events_per_minute=5)
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        simulator.close()


if __name__ == '__main__':
    main()
