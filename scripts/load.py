"""
LOAD Module - Loads transformed data into SQLite database

This is the third step in our ETL pipeline.
Handles database connections, table creation, and data insertion.
"""
import pandas as pd
import logging
from sqlalchemy import create_engine, text
import os

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WeatherLoader:
    """
    Handles loading data into the database
    
    Key concepts demonstrated:
    - Database connections
    - Table creation
    - Upsert logic (update if exists, insert if new)
    - Transaction management
    - Data integrity
    """
    
    def __init__(self, db_path: str = 'data/weather.db'):
        """
        Initialize database connection
        
        Args:
            db_path: Path to SQLite database file
        """
        self.db_path = db_path
        self.engine = None
        self._ensure_db_directory()
        self._create_engine()
        self._initialize_database()
    
    def _ensure_db_directory(self):
        """Create data directory if it doesn't exist"""
        db_dir = os.path.dirname(self.db_path)
        if db_dir and not os.path.exists(db_dir):
            os.makedirs(db_dir)
            logger.info(f"Created directory: {db_dir}")
    
    def _create_engine(self):
        """Create SQLAlchemy engine for database connection"""
        try:
            self.engine = create_engine(f'sqlite:///{self.db_path}')
            logger.info(f"✓ Connected to database: {self.db_path}")
        except Exception as e:
            logger.error(f"Failed to create database engine: {str(e)}")
            raise
    
    def _initialize_database(self):
        """Create tables if they don't exist"""
        try:
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS weather_data (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                city_name VARCHAR(100) NOT NULL,
                country_code VARCHAR(10),
                temperature_celsius DECIMAL(5,2),
                feels_like_celsius DECIMAL(5,2),
                humidity_percent INTEGER,
                pressure_hpa INTEGER,
                weather_condition VARCHAR(50),
                weather_description VARCHAR(200),
                wind_speed_mps DECIMAL(5,2),
                clouds_percent INTEGER,
                timestamp TIMESTAMP NOT NULL,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(city_name, timestamp)
            )
            """
            
            # Create index for faster queries
            create_index_sql = """
            CREATE INDEX IF NOT EXISTS idx_city_timestamp 
            ON weather_data(city_name, timestamp DESC)
            """
            
            with self.engine.connect() as conn:
                conn.execute(text(create_table_sql))
                conn.execute(text(create_index_sql))
                conn.commit()
            
            logger.info("✓ Database tables initialized")
                
        except Exception as e:
            logger.error(f"Failed to initialize database: {str(e)}")
            raise
    
    def load_data(self, df: pd.DataFrame, table_name: str = 'weather_data') -> int:
        """
        Load data into the database
        
        This implements UPSERT logic:
        - If record exists (same city + timestamp): UPDATE
        - If record is new: INSERT
        
        Args:
            df: DataFrame containing data to load
            table_name: Target table name
            
        Returns:
            Number of records loaded
        """
        if df.empty:
            logger.warning("⚠ DataFrame is empty, nothing to load")
            return 0
        
        try:
            # Select only columns that exist in database
            db_columns = [
                'city_name', 'country_code', 'temperature_celsius',
                'feels_like_celsius', 'humidity_percent', 'pressure_hpa',
                'weather_condition', 'weather_description', 'wind_speed_mps',
                'clouds_percent', 'timestamp'
            ]
            
            df_to_load = df[db_columns].copy()
            
            # Try batch insert first (faster)
            records_loaded = len(df_to_load)
            
            df_to_load.to_sql(
                table_name,
                self.engine,
                if_exists='append',
                index=False,
                method='multi'
            )
            
            logger.info(f"✓ Loaded {records_loaded} records into {table_name}")
            return records_loaded
            
        except Exception as e:
            # If batch insert fails (likely duplicates), use upsert logic
            logger.warning(f"Batch insert failed, using upsert: {str(e)}")
            return self._load_with_upsert(df, table_name)
    
    def _load_with_upsert(self, df: pd.DataFrame, table_name: str) -> int:
        """
        Load data with upsert logic (handles duplicates)
        
        This is IMPORTANT for idempotency - you can run the pipeline
        multiple times and it won't create duplicate records.
        
        Args:
            df: DataFrame to load
            table_name: Target table
            
        Returns:
            Number of records processed
        """
        db_columns = [
            'city_name', 'country_code', 'temperature_celsius',
            'feels_like_celsius', 'humidity_percent', 'pressure_hpa',
            'weather_condition', 'weather_description', 'wind_speed_mps',
            'clouds_percent', 'timestamp'
        ]
        
        df_to_load = df[db_columns].copy()
        loaded_count = 0
        
        with self.engine.connect() as conn:
            for _, row in df_to_load.iterrows():
                try:
                    # Check if record already exists
                    check_sql = text("""
                        SELECT id FROM weather_data 
                        WHERE city_name = :city_name AND timestamp = :timestamp
                    """)
                    
                    result = conn.execute(
                        check_sql,
                        {'city_name': row['city_name'], 'timestamp': row['timestamp']}
                    ).fetchone()
                    
                    if result:
                        # UPDATE existing record
                        update_sql = text("""
                            UPDATE weather_data 
                            SET temperature_celsius = :temp,
                                humidity_percent = :humidity,
                                weather_description = :description
                            WHERE city_name = :city_name AND timestamp = :timestamp
                        """)
                        
                        conn.execute(update_sql, {
                            'temp': row['temperature_celsius'],
                            'humidity': row['humidity_percent'],
                            'description': row['weather_description'],
                            'city_name': row['city_name'],
                            'timestamp': row['timestamp']
                        })
                    else:
                        # INSERT new record
                        insert_sql = text("""
                            INSERT INTO weather_data 
                            (city_name, country_code, temperature_celsius, feels_like_celsius,
                             humidity_percent, pressure_hpa, weather_condition, weather_description,
                             wind_speed_mps, clouds_percent, timestamp)
                            VALUES 
                            (:city_name, :country_code, :temp, :feels_like, :humidity,
                             :pressure, :condition, :description, :wind_speed, :clouds, :timestamp)
                        """)
                        
                        conn.execute(insert_sql, {
                            'city_name': row['city_name'],
                            'country_code': row['country_code'],
                            'temp': row['temperature_celsius'],
                            'feels_like': row['feels_like_celsius'],
                            'humidity': row['humidity_percent'],
                            'pressure': row['pressure_hpa'],
                            'condition': row['weather_condition'],
                            'description': row['weather_description'],
                            'wind_speed': row['wind_speed_mps'],
                            'clouds': row['clouds_percent'],
                            'timestamp': row['timestamp']
                        })
                    
                    loaded_count += 1
                    
                except Exception as e:
                    logger.error(f"Failed to load {row['city_name']}: {str(e)}")
                    continue
            
            conn.commit()
        
        logger.info(f"✓ Loaded {loaded_count} records using upsert")
        return loaded_count
    
    def get_latest_records(self, limit: int = 10) -> pd.DataFrame:
        """
        Retrieve latest records from database
        
        Args:
            limit: Number of records to retrieve
            
        Returns:
            DataFrame with latest weather data
        """
        query = f"""
        SELECT * FROM weather_data 
        ORDER BY timestamp DESC 
        LIMIT {limit}
        """
        
        try:
            df = pd.read_sql(query, self.engine)
            logger.info(f"✓ Retrieved {len(df)} records")
            return df
        except Exception as e:
            logger.error(f"Failed to retrieve records: {str(e)}")
            return pd.DataFrame()
    
    def close(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            logger.info("✓ Database connection closed")


# Test the loader if run directly
if __name__ == "__main__":
    from datetime import datetime
    
    # Create sample data
    sample_data = {
        'city_name': ['London', 'Paris'],
        'country_code': ['GB', 'FR'],
        'temperature_celsius': [15.0, 18.0],
        'feels_like_celsius': [14.0, 17.0],
        'humidity_percent': [75, 65],
        'pressure_hpa': [1013, 1015],
        'weather_condition': ['Clouds', 'Clear'],
        'weather_description': ['overcast clouds', 'clear sky'],
        'wind_speed_mps': [5.5, 3.2],
        'clouds_percent': [90, 10],
        'timestamp': [datetime.now(), datetime.now()]
    }
    
    df = pd.DataFrame(sample_data)
    
    # Test loading
    loader = WeatherLoader()
    records_loaded = loader.load_data(df)
    print(f"\n✓ Loaded {records_loaded} records")
    
    # Test retrieval
    latest = loader.get_latest_records(5)
    print(f"\n✓ Latest records:")
    print(latest[['city_name', 'temperature_celsius', 'weather_description']])
    
    loader.close()