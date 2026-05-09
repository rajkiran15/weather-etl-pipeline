"""
Main ETL Script - Orchestrates the complete weather data pipeline

This script brings together Extract, Transform, and Load into one workflow.
This is what you'd actually run to execute the pipeline.
"""
import os
import sys
import logging
from datetime import datetime
from dotenv import load_dotenv

# Import our ETL components
# (In production, these would be in a package structure)
# For now, we'll assume they're in the same directory

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/pipeline.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def run_weather_pipeline():
    """
    Main ETL pipeline function
    
    Workflow:
    1. EXTRACT: Get data from API
    2. TRANSFORM: Clean and validate
    3. LOAD: Save to database
    4. VERIFY: Check the results
    """
    start_time = datetime.now()
    
    logger.info("=" * 60)
    logger.info("🚀 STARTING WEATHER DATA PIPELINE")
    logger.info("=" * 60)
    
    try:
        # ===== SETUP =====
        # Load environment variables (API key)
        load_dotenv()
        api_key = os.getenv('OPENWEATHER_API_KEY')
        
        if not api_key:
            raise ValueError(
                "❌ OPENWEATHER_API_KEY not found!\n"
                "Please create a .env file with your API key.\n"
                "Get one free at: https://openweathermap.org/api"
            )
        
        # Define cities to track
        # You can add more cities here!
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
        
        # ===== STEP 1: EXTRACT =====
        logger.info("\n📥 STEP 1: EXTRACT - Fetching data from API")
        logger.info("-" * 60)
        
        # This would normally be: from extract import WeatherExtractor
        # For this demo, we'll show the logic
        from extract import WeatherExtractor
        
        extractor = WeatherExtractor(api_key)
        raw_data = extractor.extract_multiple_cities(cities, delay=0.5)
        
        if not raw_data:
            logger.error("❌ No data extracted. Exiting pipeline.")
            return {
                'status': 'failed',
                'error': 'No data extracted from API'
            }
        
        logger.info(f"✅ Extracted {len(raw_data)} cities successfully")
        
        # ===== STEP 2: TRANSFORM =====
        logger.info("\n🔄 STEP 2: TRANSFORM - Cleaning and validating")
        logger.info("-" * 60)
        
        from transform import WeatherTransformer
        
        transformer = WeatherTransformer()
        transformed_df = transformer.transform_multiple_records(raw_data)
        
        if transformed_df.empty:
            logger.error("❌ No valid data after transformation. Exiting.")
            return {
                'status': 'failed',
                'error': 'All records failed validation'
            }
        
        logger.info(f"✅ Transformed {len(transformed_df)} valid records")
        
        # Show a preview of the data
        logger.info("\n📊 Sample of transformed data:")
        for _, row in transformed_df.head(3).iterrows():
            logger.info(
                f"  {row['city_name']}: {row['temperature_celsius']}°C, "
                f"{row['weather_description']}"
            )
        
        # ===== STEP 3: LOAD =====
        logger.info("\n💾 STEP 3: LOAD - Saving to database")
        logger.info("-" * 60)
        
        from load import WeatherLoader
        
        loader = WeatherLoader()
        records_loaded = loader.load_data(transformed_df)
        
        logger.info(f"✅ Loaded {records_loaded} records into database")
        
        # ===== STEP 4: VERIFY =====
        logger.info("\n✓ STEP 4: VERIFY - Checking loaded data")
        logger.info("-" * 60)
        
        latest_records = loader.get_latest_records(limit=5)
        
        if not latest_records.empty:
            logger.info("Recent data in database:")
            for _, row in latest_records.iterrows():
                logger.info(
                    f"  {row['city_name']}: {row['temperature_celsius']}°C "
                    f"at {row['timestamp']}"
                )
        
        loader.close()
        
        # ===== PIPELINE METRICS =====
        end_time = datetime.now()
        execution_time = (end_time - start_time).total_seconds()
        
        logger.info("\n" + "=" * 60)
        logger.info("✅ PIPELINE COMPLETED SUCCESSFULLY!")
        logger.info("=" * 60)
        logger.info(f"⏱️  Execution time: {execution_time:.2f} seconds")
        logger.info(f"🌍 Cities processed: {len(cities)}")
        logger.info(f"📊 Records loaded: {records_loaded}")
        logger.info(f"📈 Success rate: {len(raw_data)/len(cities)*100:.1f}%")
        logger.info("=" * 60)
        
        return {
            'status': 'success',
            'records_loaded': records_loaded,
            'execution_time': execution_time,
            'cities_processed': len(cities)
        }
        
    except Exception as e:
        logger.error(f"\n❌ PIPELINE FAILED: {str(e)}", exc_info=True)
        return {
            'status': 'failed',
            'error': str(e)
        }


def main():
    """
    Entry point for the script
    
    This is what gets called when you run:
    python weather_etl.py
    """
    # Ensure logs directory exists
    os.makedirs('logs', exist_ok=True)
    
    # Run the pipeline
    result = run_weather_pipeline()
    
    # Exit with appropriate code (0 = success, 1 = failure)
    if result and result.get('status') == 'success':
        print("\n🎉 Pipeline completed successfully!")
        print("Check logs/pipeline.log for details")
        sys.exit(0)
    else:
        print("\n❌ Pipeline failed!")
        print(f"Error: {result.get('error', 'Unknown error')}")
        print("Check logs/pipeline.log for details")
        sys.exit(1)


if __name__ == "__main__":
    main()