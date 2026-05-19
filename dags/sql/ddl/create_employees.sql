CREATE TABLE IF NOT EXISTS main.default.employees (
    employee_id   INT,
    first_name    STRING,
    last_name     STRING,
    department    STRING,
    salary        DOUBLE,
    hire_date     DATE
)
USING DELTA;
