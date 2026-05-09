"""
Airflow DAG for Weather Data Pipeline

This DAG automates the weather pipeline to run daily at 9 AM.
It orchestrates Extract → Transform → Load with monitoring and retries.

KEY AIRFLOW CONCEPTS:
- DAG: Directed Acyclic Graph (your workflow)
- Task: Individual unit of work
- Operator: Template for a task
- Dependencies: Order of execution (>>)
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import os
import sys

# Add scripts directory to Python path so we can import our modules
scripts_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'scripts')
sys.path.append(scripts_dir)

# Import our ETL components
from extract import WeatherExtractor
from transform import WeatherTransformer
from load import WeatherLoader

# ================================================================
# DAG DEFAULT ARGUMENTS
# ================================================================
# These apply to all tasks in the DAG

default_args = {
    'owner': 'data-engineering-team',      # Who owns this DAG
    'depends_on_past': False,              # Don't wait for previous runs to succeed
    'start_date': datetime(2024, 1, 1),    # When DAG starts being scheduled
    'email': ['alerts@yourcompany.com'],   # Who gets alerts
    'email_on_failure': True,              # Send email if task fails
    'email_on_retry': False,               # Don't email on retry
    'retries': 2,                          # Retry failed tasks 2 times
    'retry_delay': timedelta(minutes=5),   # Wait 5 minutes between retries
}

# ================================================================
# CREATE THE DAG
# ================================================================

dag = DAG(
    'weather_data_pipeline',                    # DAG name (shows in Airflow UI)
    default_args=default_args,
    description='Daily weather data ETL pipeline',
    schedule_interval='0 9 * * *',              # Cron: Daily at 9 AM
    catchup=False,                              # Don't backfill past runs
    tags=['weather', 'etl', 'daily'],           # Tags for organization
)

# ================================================================
# TASK FUNCTIONS
# ================================================================
# Each function becomes a task in the DAG

def extract_weather_data(**context):
    """
    TASK 1: Extract weather data from API
    
    Context is Airflow's way of passing runtime info to tasks
    We use it to push/pull data between tasks (XCom)
    """
    from dotenv import load_dotenv
    load_dotenv()
    
    api_key = os.getenv('OPENWEATHER_API_KEY')
    if not api_key:
        raise ValueError("OPENWEATHER_API_KEY not found in environment")
    
    # Cities to fetch
    cities = [
        ('London', 'GB'),
        ('New York', 'US'),
        ('Tokyo', 'JP'),
        ('Paris', 'FR'),
        ('Sydney', 'AU'),
        ('Mumbai', 'IN'),
        ('Berlin', 'DE'),
        ('Toronto', 'CA'),
        ('Dubai', 'AE'),
        ('Singapore', 'SG')
    ]
    
    # Extract data
    extractor = WeatherExtractor(api_key)
    raw_data = extractor.extract_multiple_cities(cities, delay=0.5)
    
    # Push data to XCom (Airflow's inter-task communication)
    # This makes data available to the next task
    context['task_instance'].xcom_push(key='raw_data', value=raw_data)
    
    return len(raw_data)  # Return value shows in logs


def transform_weather_data(**context):
    """
    TASK 2: Transform and clean the extracted data
    
    Pulls data from previous task, transforms it, pushes to next task
    """
    # Pull data from extract task using XCom
    raw_data = context['task_instance'].xcom_pull(
        task_ids='extract_data',  # Name of the previous task
        key='raw_data'
    )
    
    if not raw_data:
        raise ValueError("No data received from extract task")
    
    # Transform the data
    transformer = WeatherTransformer()
    transformed_df = transformer.transform_multiple_records(raw_data)
    
    # Convert DataFrame to dict for XCom
    # (XCom can't handle DataFrames directly)
    data_dict = transformed_df.to_dict('records')
    
    # Push to next task
    context['task_instance'].xcom_push(key='transformed_data', value=data_dict)
    
    return len(transformed_df)


def load_weather_data(**context):
    """
    TASK 3: Load transformed data into database
    """
    import pandas as pd
    
    # Pull data from transform task
    data_dict = context['task_instance'].xcom_pull(
        task_ids='transform_data',
        key='transformed_data'
    )
    
    if not data_dict:
        raise ValueError("No data received from transform task")
    
    # Convert back to DataFrame
    df = pd.DataFrame(data_dict)
    
    # Load into database
    loader = WeatherLoader()
    records_loaded = loader.load_data(df)
    loader.close()
    
    return records_loaded


def check_data_quality(**context):
    """
    TASK 4: Verify data quality after loading
    
    This is CRITICAL - always verify your data!
    If quality checks fail, the DAG fails and alerts are sent
    """
    import pandas as pd
    from sqlalchemy import text
    
    loader = WeatherLoader()
    
    # CHECK 1: Verify recent data exists
    latest_records = loader.get_latest_records(limit=10)
    
    if latest_records.empty:
        raise ValueError("❌ Quality Check Failed: No recent data found")
    
    # CHECK 2: Verify no null values in critical fields
    critical_fields = ['city_name', 'temperature_celsius', 'timestamp']
    null_counts = latest_records[critical_fields].isnull().sum()
    
    if null_counts.any():
        raise ValueError(f"❌ Quality Check Failed: Null values found: {null_counts}")
    
    # CHECK 3: Verify temperature ranges are reasonable
    temp_min = latest_records['temperature_celsius'].min()
    temp_max = latest_records['temperature_celsius'].max()
    
    if temp_min < -90 or temp_max > 60:
        raise ValueError(
            f"❌ Quality Check Failed: Temperature out of range: {temp_min} to {temp_max}"
        )
    
    # CHECK 4: Count total records in database
    with loader.engine.connect() as conn:
        count_query = text("SELECT COUNT(*) as total FROM weather_data")
        total_records = conn.execute(count_query).fetchone()[0]
    
    loader.close()
    
    print(f"✅ Data quality checks passed!")
    print(f"📊 Total records in database: {total_records}")
    
    return total_records


# ================================================================
# CREATE TASKS
# ================================================================
# Each PythonOperator wraps a Python function as an Airflow task

extract_task = PythonOperator(
    task_id='extract_data',              # Unique task identifier
    python_callable=extract_weather_data, # Function to call
    provide_context=True,                 # Pass context to function
    dag=dag,                              # Which DAG this belongs to
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_weather_data,
    provide_context=True,
    dag=dag,
)

load_task = PythonOperator(
    task_id='load_data',
    python_callable=load_weather_data,
    provide_context=True,
    dag=dag,
)

quality_check_task = PythonOperator(
    task_id='data_quality_check',
    python_callable=check_data_quality,
    provide_context=True,
    dag=dag,
)

# ================================================================
# DEFINE TASK DEPENDENCIES
# ================================================================
# The >> operator means "runs before"
# This creates the DAG structure: A >> B >> C >> D

extract_task >> transform_task >> load_task >> quality_check_task

# Equivalent to:
# 1. extract_task runs first
# 2. When extract succeeds, transform_task runs
# 3. When transform succeeds, load_task runs
# 4. When load succeeds, quality_check_task runs

# If any task fails:
# - Downstream tasks don't run
# - Task retries 2 times (from default_args)
# - If still fails, email alert is sent
# - DAG shows as failed in UI

# ================================================================
# CRON SCHEDULE EXPLAINED
# ================================================================
# schedule_interval='0 9 * * *'
#                    │ │ │ │ │
#                    │ │ │ │ └─── Day of week (0-6, Sunday=0)
#                    │ │ │ └───── Month (1-12)
#                    │ │ └─────── Day of month (1-31)
#                    │ └───────── Hour (0-23)
#                    └─────────── Minute (0-59)
#
# Examples:
# '0 9 * * *'     = Daily at 9 AM
# '0 */2 * * *'   = Every 2 hours
# '*/15 * * * *'  = Every 15 minutes
# '0 0 * * 0'     = Weekly on Sunday at midnight
# '0 0 1 * *'     = Monthly on 1st at midnight
# None            = Manual trigger only
# '@daily'        = Same as '0 0 * * *'
# '@hourly'       = Same as '0 * * * *'

# ================================================================
# MONITORING IN AIRFLOW UI
# ================================================================
# 
# After deploying this DAG, you can:
# 
# 1. View in UI: http://localhost:8080
# 2. See DAG runs (successful/failed)
# 3. See task duration (identify bottlenecks)
# 4. See logs for each task
# 5. Manually trigger runs
# 6. See Gantt chart of execution timeline
# 7. Set up alerts and SLAs
# 
# ================================================================