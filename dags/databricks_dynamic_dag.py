import os
import yaml
from airflow.models import Variable
from airflow.sdk import dag
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.operators.empty import EmptyOperator

_DAG_DIR = os.path.dirname(__file__)
CONFIG_PATH = os.path.join(_DAG_DIR, "config", "tables.yml")
DDL_DIR = os.path.join(_DAG_DIR, "sql", "ddl")
DML_DIR = os.path.join(_DAG_DIR, "sql", "dml")

with open(CONFIG_PATH) as f:
    _tables = yaml.safe_load(f)["tables"]


@dag(
    dag_id="databricks_dynamic_tables",
    schedule=None,
    catchup=False,
    tags=["databricks"],
    template_searchpath=[DDL_DIR, DML_DIR],
)
def databricks_dynamic_dag():

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    http_path = Variable.get("databricks_http_path")

    for table in _tables:
        create = DatabricksSqlOperator(
            task_id=f"create_{table}",
            databricks_conn_id="databricks_default",
            sql=f"create_{table}.sql",
            http_path=http_path,
        )

        insert = DatabricksSqlOperator(
            task_id=f"insert_{table}",
            databricks_conn_id="databricks_default",
            sql=f"insert_{table}.sql",
            http_path=http_path,
        )

        start >> create >> insert >> end


databricks_dynamic_dag()