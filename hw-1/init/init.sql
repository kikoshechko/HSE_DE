CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.weather_daily (
    city           VARCHAR(50)   NOT NULL,
    date           DATE          NOT NULL,
    temp_max       NUMERIC(4,1),
    temp_min       NUMERIC(4,1),
    precipitation  NUMERIC(5,1),
    wind_speed_max NUMERIC(5,1),
    loaded_at      TIMESTAMP     DEFAULT now(),
    PRIMARY KEY (city, date)
);
