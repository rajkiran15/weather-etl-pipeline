-- ================================================================
-- WEATHER DATA WAREHOUSE SCHEMA
-- ================================================================
-- This defines the structure of our data warehouse tables.
-- Run this to create tables manually, or the Python code creates them automatically.

-- ================================================================
-- MAIN TABLE: weather_data
-- ================================================================
-- This is a FACT TABLE - stores measurements/events over time
-- In data warehouse terminology, this captures "facts" (observations)

CREATE TABLE IF NOT EXISTS weather_data (
    -- Primary key (unique identifier for each record)
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    
    -- Dimension attributes (who/what/where)
    city_name VARCHAR(100) NOT NULL,
    country_code VARCHAR(10),
    
    -- Fact measurements (the actual data we're tracking)
    temperature_celsius DECIMAL(5,2),
    feels_like_celsius DECIMAL(5,2),
    humidity_percent INTEGER,
    pressure_hpa INTEGER,
    weather_condition VARCHAR(50),
    weather_description VARCHAR(200),
    wind_speed_mps DECIMAL(5,2),
    clouds_percent INTEGER,
    
    -- Time dimension (when)
    timestamp TIMESTAMP NOT NULL,        -- When weather was measured
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,  -- When we loaded it (audit)
    
    -- Constraints
    -- This prevents duplicate measurements for same city at same time
    UNIQUE(city_name, timestamp)
);

-- ================================================================
-- INDEXES FOR QUERY PERFORMANCE
-- ================================================================
-- Indexes speed up queries but slow down inserts (trade-off)
-- Create indexes on columns you frequently filter/sort by

-- Index for queries like: "Get weather for London over time"
CREATE INDEX IF NOT EXISTS idx_city_timestamp 
ON weather_data(city_name, timestamp DESC);

-- Index for queries like: "Get all weather from last week"
CREATE INDEX IF NOT EXISTS idx_timestamp 
ON weather_data(timestamp DESC);

-- Index for queries like: "Find all cities with temperature > 30"
CREATE INDEX IF NOT EXISTS idx_temperature
ON weather_data(temperature_celsius);

-- ================================================================
-- METADATA TABLE: pipeline_runs
-- ================================================================
-- This tracks pipeline execution history
-- Good practice for monitoring and debugging

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_date DATE NOT NULL,
    records_extracted INTEGER,       -- How many cities we tried
    records_loaded INTEGER,           -- How many successfully loaded
    records_failed INTEGER,           -- How many failed validation
    status VARCHAR(20),               -- 'success' or 'failed'
    error_message TEXT,               -- If failed, why?
    execution_time_seconds DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ================================================================
-- EXAMPLE QUERIES
-- ================================================================
-- Here are some common queries you'd run on this data

-- 1. Get latest weather for all cities
-- ------------------------------------------------------------
-- SELECT city_name, temperature_celsius, weather_description, timestamp
-- FROM weather_data
-- WHERE id IN (
--     SELECT MAX(id)
--     FROM weather_data
--     GROUP BY city_name
-- )
-- ORDER BY temperature_celsius DESC;

-- 2. Temperature trend for a specific city (last 7 days)
-- ------------------------------------------------------------
-- SELECT 
--     DATE(timestamp) as date,
--     AVG(temperature_celsius) as avg_temp,
--     MIN(temperature_celsius) as min_temp,
--     MAX(temperature_celsius) as max_temp
-- FROM weather_data
-- WHERE city_name = 'London'
-- GROUP BY DATE(timestamp)
-- ORDER BY date DESC
-- LIMIT 7;

-- 3. Find cities with extreme weather
-- ------------------------------------------------------------
-- SELECT city_name, temperature_celsius, humidity_percent, 
--        weather_condition, timestamp
-- FROM weather_data
-- WHERE id IN (
--     SELECT MAX(id) FROM weather_data GROUP BY city_name
-- )
-- AND (
--     temperature_celsius > 35    -- Very hot
--     OR temperature_celsius < 0  -- Freezing
--     OR humidity_percent > 90    -- Very humid
-- )
-- ORDER BY temperature_celsius DESC;

-- 4. Compare multiple cities
-- ------------------------------------------------------------
-- SELECT city_name, 
--        temperature_celsius,
--        humidity_percent,
--        weather_description
-- FROM weather_data
-- WHERE city_name IN ('London', 'New York', 'Tokyo')
-- AND id IN (
--     SELECT MAX(id) FROM weather_data 
--     WHERE city_name IN ('London', 'New York', 'Tokyo')
--     GROUP BY city_name
-- )
-- ORDER BY temperature_celsius DESC;

-- 5. City statistics summary
-- ------------------------------------------------------------
-- SELECT 
--     city_name,
--     COUNT(*) as total_records,
--     ROUND(AVG(temperature_celsius), 2) as avg_temp,
--     ROUND(MIN(temperature_celsius), 2) as min_temp,
--     ROUND(MAX(temperature_celsius), 2) as max_temp
-- FROM weather_data
-- GROUP BY city_name
-- ORDER BY total_records DESC;

-- ================================================================
-- SCHEMA DESIGN NOTES
-- ================================================================
-- 
-- WHY THIS DESIGN?
-- 
-- 1. Simple Start: One table is enough for this use case
--    In production, you might split into:
--    - cities (dimension table with city metadata)
--    - weather_facts (just measurements)
-- 
-- 2. Composite Unique Key: (city_name, timestamp)
--    Prevents duplicates while allowing:
--    - Same city at different times ✓
--    - Different cities at same time ✓
--    - Same city at same time ✗ (duplicate)
-- 
-- 3. Two Timestamps:
--    - timestamp: Source system time (when weather measured)
--    - loaded_at: Our system time (for auditing)
--    This is CRITICAL for debugging data issues!
-- 
-- 4. Indexes:
--    - Speed up common queries
--    - Trade-off: Slower inserts (acceptable for daily batch)
--    - In production: Monitor query performance and add indexes as needed
-- 
-- 5. Data Types:
--    - DECIMAL(5,2): Allows -999.99 to 999.99 (good for temperatures)
--    - INTEGER: Whole numbers (humidity, pressure)
--    - VARCHAR: Variable-length strings
--    - TIMESTAMP: Date and time combined
-- 
-- ================================================================
-- SCALING CONSIDERATIONS
-- ================================================================
-- 
-- Current design works for:
-- - Thousands of cities
-- - Daily updates
-- - Years of history
-- - Analytical queries
-- 
-- If you needed to scale to millions of records:
-- 1. Partition by date (weather_data_2024_01, weather_data_2024_02...)
-- 2. Move to columnar database (Snowflake, BigQuery, Redshift)
-- 3. Add summary/aggregate tables
-- 4. Implement data retention policy (keep only last N years)
-- 
-- ================================================================