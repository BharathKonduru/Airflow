import os
import csv
from airflow.sdk import dag
from airflow.sensors.python import PythonSensor
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.models import Variable

SOURCE_DIR = os.path.join(os.path.dirname(__file__), "source_files")
FILE_NAME = "test.txt"
FILE_PATH = os.path.join(SOURCE_DIR, FILE_NAME)


def _file_exists():
    return os.path.isfile(FILE_PATH)


def _build_create_table_sql(**context):
    table_name = os.path.splitext(FILE_NAME)[0]

    with open(FILE_PATH) as f:
        reader = csv.reader(f)
        first_row = next(reader)

    def _infer_type(val):
        val = val.strip()
        try:
            int(val)
            return "INT"
        except ValueError:
            pass
        try:
            float(val)
            return "DOUBLE"
        except ValueError:
            return "STRING"

    columns = [f"col_{i + 1}  {_infer_type(v)}" for i, v in enumerate(first_row)]
    col_defs = ",\n    ".join(columns)

    sql = (
        f"CREATE TABLE IF NOT EXISTS main.default.{table_name} (\n"
        f"    {col_defs}\n"
        f")\nUSING DELTA;"
    )
    return sql


@dag(
    dag_id="file_watcher_create_table",
    schedule=None,
    catchup=False,
    tags=["databricks", "file_sensor"],
)
def file_watcher_dag():

    start = EmptyOperator(
        task_id = "start"
    )

    wait_for_file = PythonSensor(
        task_id="wait_for_file",
        python_callable=_file_exists,
        poke_interval=30,       # check every 30 seconds
        timeout=3600,           # give up after 1 hour
        mode="reschedule",      # frees the worker slot while waiting
    )

    build_sql = PythonOperator(
        task_id="build_create_table_sql",
        python_callable=_build_create_table_sql,
    )

    create_table = DatabricksSqlOperator(
        task_id="create_table_in_databricks",
        databricks_conn_id="databricks_default",
        http_path=Variable.get("databricks_http_path"),
        sql="{{ ti.xcom_pull(task_ids='build_create_table_sql') }}",
    )

    end = EmptyOperator(
        task_id = "end"
    )

    start >> wait_for_file >> build_sql >> create_table >> end


file_watcher_dag()
