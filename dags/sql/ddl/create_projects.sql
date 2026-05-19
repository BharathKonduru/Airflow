CREATE TABLE IF NOT EXISTS main.default.projects (
    project_id   INT,
    project_name STRING,
    department_id INT,
    start_date   DATE,
    end_date     DATE,
    budget       DOUBLE
)
USING DELTA;