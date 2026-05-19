CREATE TABLE IF NOT EXISTS main.default.departments (
    department_id   INT,
    department_name STRING,
    manager_id      INT,
    location_id     INT
)
USING DELTA;