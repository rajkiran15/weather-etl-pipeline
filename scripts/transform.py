"""
TRANSFORM Module - Cleans and transforms raw weather data

This is the second step in our ETL pipeline.
Takes messy API data and converts it into clean, structured data.
"""
import pandas as pd
import logging
from typing import List, Dict
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WeatherTransformer:
    """
    Handles transformation of raw weather data
    
    Key concepts demonstrated:
    - Data cleaning
    - Type conversions
    - Data validation
    - Quality checks
    - Handling missing/invalid data
    """
    
    @staticmethod
    def kelvin_to_celsius(kelvin: float) -> float:
        """Convert temperature from Kelvin to Celsius"""
        return round(kelvin - 273.15, 2)
    
    def transform_single_record(self, raw_data: Dict) -> Dict:
        """
        Transform one weather record from API format to our format
        
        Args:
            raw_data: Raw JSON from API
            
        Returns:
            Clean, structured dictionary
        """
        try:
            # Extract only the fields we need and transform them
            transformed = {
                'city_name': raw_data['name'],
                'country_code': raw_data['sys']['country'],
                
                # Convert temperatures from Kelvin to Celsius
                'temperature_celsius': self.kelvin_to_celsius(raw_data['main']['temp']),
                'feels_like_celsius': self.kelvin_to_celsius(raw_data['main']['feels_like']),
                
                # Direct mappings
                'humidity_percent': raw_data['main']['humidity'],
                'pressure_hpa': raw_data['main']['pressure'],
                'weather_condition': raw_data['weather'][0]['main'],
                'weather_description': raw_data['weather'][0]['description'],
                'wind_speed_mps': raw_data['wind']['speed'],
                'clouds_percent': raw_data['clouds']['all'],
                
                # Convert Unix timestamp to datetime
                'timestamp': datetime.fromtimestamp(raw_data['dt'])
            }
            
            return transformed
            
        except KeyError as e:
            logger.error(f"Missing field in raw data: {e}")
            raise
        except Exception as e:
            logger.error(f"Error transforming record: {str(e)}")
            raise
    
    def transform_multiple_records(self, raw_data_list: List[Dict]) -> pd.DataFrame:
        """
        Transform multiple records into a pandas DataFrame
        
        Args:
            raw_data_list: List of raw API responses
            
        Returns:
            Clean pandas DataFrame ready for loading
        """
        transformed_records = []
        failed_records = 0
        
        # Transform each record
        for raw_data in raw_data_list:
            try:
                transformed = self.transform_single_record(raw_data)
                transformed_records.append(transformed)
            except Exception as e:
                city = raw_data.get('name', 'Unknown')
                logger.error(f"Failed to transform {city}: {str(e)}")
                failed_records += 1
                continue
        
        if failed_records > 0:
            logger.warning(f"⚠ Failed to transform {failed_records} records")
        
        # Create DataFrame
        df = pd.DataFrame(transformed_records)
        
        # Apply data quality checks
        df = self.validate_data(df)
        
        logger.info(f"✓ Successfully transformed {len(df)} records")
        return df
    
    def validate_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Validate and clean the data
        
        This is CRITICAL - bad data leads to bad decisions!
        
        Args:
            df: DataFrame to validate
            
        Returns:
            Cleaned DataFrame with invalid records removed
        """
        original_count = len(df)
        
        # Remove exact duplicates
        df = df.drop_duplicates(subset=['city_name', 'timestamp'])
        
        # Validate temperature ranges
        # Earth's recorded temps: -89.2°C to 56.7°C
        # We use slightly wider range for safety
        df = df[
            (df['temperature_celsius'] >= -90) & 
            (df['temperature_celsius'] <= 60)
        ]
        
        # Validate humidity (must be 0-100%)
        df = df[
            (df['humidity_percent'] >= 0) & 
            (df['humidity_percent'] <= 100)
        ]
        
        # Validate atmospheric pressure
        # Normal range: 870 to 1085 hPa
        df = df[
            (df['pressure_hpa'] >= 870) & 
            (df['pressure_hpa'] <= 1085)
        ]
        
        # Remove rows with null values in critical fields
        critical_fields = ['city_name', 'temperature_celsius', 'timestamp']
        df = df.dropna(subset=critical_fields)
        
        removed_count = original_count - len(df)
        if removed_count > 0:
            logger.warning(f"⚠ Removed {removed_count} invalid records")
        
        return df


# Test the transformer if run directly
if __name__ == "__main__":
    # Sample raw data for testing
    sample_data = {
        'name': 'London',
        'sys': {'country': 'GB'},
        'main': {
            'temp': 288.15,        # 15°C in Kelvin
            'feels_like': 287.15,  # 14°C in Kelvin
            'humidity': 75,
            'pressure': 1013
        },
        'weather': [
            {'main': 'Clouds', 'description': 'overcast clouds'}
        ],
        'wind': {'speed': 5.5},
        'clouds': {'all': 90},
        'dt': 1709366400  # Unix timestamp
    }
    
    transformer = WeatherTransformer()
    
    # Test single record
    print("Testing single record transformation:")
    transformed = transformer.transform_single_record(sample_data)
    for key, value in transformed.items():
        print(f"  {key}: {value}")
    
    # Test DataFrame transformation
    print("\nTesting DataFrame transformation:")
    df = transformer.transform_multiple_records([sample_data])
    print(f"  Shape: {df.shape}")
    print(f"  Columns: {list(df.columns)}")
    print("\n✓ Transformation successful!")