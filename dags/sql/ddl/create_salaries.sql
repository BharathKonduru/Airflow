CREATE TABLE IF NOT EXISTS main.default.salaries (
    salary_id    INT,
    employee_id  INT,
    amount       DOUBLE,
    effective_date DATE,
    salary_type  STRING
)
USING DELTA;