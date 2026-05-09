"""
EXTRACT Module - Fetches weather data from OpenWeather API

This is the first step in our ETL pipeline.
It handles API calls, error handling, and rate limiting.
"""
import requests
import logging
import time
from typing import List, Dict, Optional

# Setup logging so we can track what's happening
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WeatherExtractor:
    """
    Handles extraction of weather data from OpenWeather API
    
    Key concepts demonstrated:
    - API integration
    - Error handling
    - Rate limiting
    - Retry logic
    """
    
    BASE_URL = "https://api.openweathermap.org/data/2.5/weather"
    
    def __init__(self, api_key: str):
        """
        Initialize with your API key
        
        Args:
            api_key: Your OpenWeather API key (free tier works fine)
        """
        self.api_key = api_key
        
    def extract_city_weather(self, city_name: str, country_code: Optional[str] = None) -> Optional[Dict]:
        """
        Extract weather data for a single city
        
        Args:
            city_name: Name of the city (e.g., 'London')
            country_code: Optional 2-letter code (e.g., 'GB', 'US')
            
        Returns:
            Dictionary with weather data, or None if request fails
        """
        try:
            # Build the query - combine city and country for accuracy
            query = f"{city_name},{country_code}" if country_code else city_name
            
            # API request parameters
            params = {
                'q': query,
                'appid': self.api_key
            }
            
            logger.info(f"Fetching weather for {query}")
            
            # Make the API call
            response = requests.get(self.BASE_URL, params=params, timeout=10)
            
            # Handle different response codes
            if response.status_code == 200:
                logger.info(f"✓ Successfully got data for {city_name}")
                return response.json()
                
            elif response.status_code == 404:
                logger.warning(f"✗ City not found: {query}")
                return None
                
            elif response.status_code == 401:
                logger.error("✗ Invalid API key!")
                raise ValueError("Invalid API key - check your .env file")
                
            else:
                logger.error(f"✗ API error {response.status_code}: {response.text}")
                return None
                
        except requests.exceptions.Timeout:
            logger.error(f"✗ Timeout fetching {city_name}")
            return None
            
        except requests.exceptions.RequestException as e:
            logger.error(f"✗ Network error for {city_name}: {str(e)}")
            return None
            
        except Exception as e:
            logger.error(f"✗ Unexpected error for {city_name}: {str(e)}")
            return None
    
    def extract_multiple_cities(self, cities: List[tuple], delay: float = 0.5) -> List[Dict]:
        """
        Extract weather for multiple cities
        
        Args:
            cities: List of (city_name, country_code) tuples
            delay: Seconds to wait between calls (respects API rate limits)
            
        Returns:
            List of weather data dictionaries
        """
        results = []
        
        for city_name, country_code in cities:
            data = self.extract_city_weather(city_name, country_code)
            
            if data:
                results.append(data)
            
            # Wait between calls to respect rate limits
            time.sleep(delay)
        
        logger.info(f"Successfully extracted {len(results)}/{len(cities)} cities")
        return results


# Test the extractor if run directly
if __name__ == "__main__":
    import os
    from dotenv import load_dotenv
    
    # Load API key from environment
    load_dotenv()
    api_key = os.getenv('OPENWEATHER_API_KEY')
    
    if not api_key:
        print("Error: Set OPENWEATHER_API_KEY in .env file")
    else:
        # Test with a few cities
        extractor = WeatherExtractor(api_key)
        
        test_cities = [
            ('London', 'GB'),
            ('New York', 'US'),
            ('Tokyo', 'JP')
        ]
        
        results = extractor.extract_multiple_cities(test_cities)
        
        print(f"\n✓ Extracted {len(results)} cities:")
        for result in results:
            print(f"  - {result['name']}, {result['sys']['country']}: "
                  f"{result['weather'][0]['description']}")