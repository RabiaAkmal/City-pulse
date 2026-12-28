-- Run once on an existing database. Keeps all stored data. Safe to run twice.
ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS aqi_level TEXT;
ALTER TABLE weather_data DROP CONSTRAINT IF EXISTS weather_data_country_code_observed_at_key;
ALTER TABLE weather_data DROP CONSTRAINT IF EXISTS weather_data_country_code_city_observed_at_key;
ALTER TABLE weather_data ADD CONSTRAINT weather_data_country_code_city_observed_at_key
    UNIQUE (country_code, city, observed_at);
CREATE INDEX IF NOT EXISTS idx_indicator_batch ON indicator_data(source_batch);

-- Only capital cities are collected now.
DELETE FROM weather_data WHERE city IN ('Lahore', 'Karachi', 'Peshawar');
