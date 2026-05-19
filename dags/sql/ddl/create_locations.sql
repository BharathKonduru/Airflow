CREATE TABLE IF NOT EXISTS main.default.locations (
    location_id  INT,
    city         STRING,
    state        STRING,
    country      STRING,
    postal_code  STRING
)
USING DELTA;