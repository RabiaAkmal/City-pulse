CREATE TABLE IF NOT EXISTS batches (
    id UUID PRIMARY KEY,
    source TEXT NOT NULL,
    file_path TEXT,
    content_hash TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued','processing','completed','failed','dead_letter')),
    attempts INTEGER NOT NULL DEFAULT 0,
    record_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(source, content_hash)
);

CREATE TABLE IF NOT EXISTS indicator_data (
    id BIGSERIAL PRIMARY KEY,
    country_code VARCHAR(3) NOT NULL,
    country_name TEXT NOT NULL,
    indicator_code TEXT NOT NULL,
    indicator_name TEXT NOT NULL,
    year INTEGER NOT NULL,
    value DOUBLE PRECISION,
    gdp_per_capita DOUBLE PRECISION,
    yoy_change DOUBLE PRECISION,
    source_batch UUID REFERENCES batches(id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(country_code, indicator_code, year)
);
CREATE INDEX IF NOT EXISTS idx_indicator_country_year ON indicator_data(country_code, year);
CREATE INDEX IF NOT EXISTS idx_indicator_code_year ON indicator_data(indicator_code, year);
CREATE INDEX IF NOT EXISTS idx_indicator_batch ON indicator_data(source_batch);

CREATE TABLE IF NOT EXISTS weather_data (
    id BIGSERIAL PRIMARY KEY,
    country_code VARCHAR(3) NOT NULL,
    city TEXT NOT NULL,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temperature_c DOUBLE PRECISION,
    relative_humidity DOUBLE PRECISION,
    wind_speed_kmh DOUBLE PRECISION,
    pm2_5 DOUBLE PRECISION,
    us_aqi DOUBLE PRECISION,
    aqi_level TEXT,
    observed_at TIMESTAMPTZ NOT NULL,
    source_batch UUID REFERENCES batches(id),
    UNIQUE(country_code, city, observed_at)
);

CREATE TABLE IF NOT EXISTS dead_letters (
    id BIGSERIAL PRIMARY KEY,
    batch_id UUID UNIQUE,
    payload JSONB NOT NULL,
    error_message TEXT,
    attempts INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
