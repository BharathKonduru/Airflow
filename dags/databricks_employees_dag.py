import os
from airflow.models import Variable
from airflow.sdk import dag
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.operators.empty import EmptyOperator

_SQL = os.path.join(os.path.dirname(__file__), "sql")
DDL_DIR = os.path.join(_SQL, "ddl")
DML_DIR = os.path.join(_SQL, "dml")

@dag(
    dag_id="databricks_employees",
    schedule=None,
    catchup=False,
    tags=["databricks"],
    template_searchpath=[DDL_DIR, DML_DIR],
)
def databricks_employees_dag():

    start = EmptyOperator(
        task_id = "start"
    )

    http_path = Variable.get("databricks_http_path")

    create_table = DatabricksSqlOperator(
        task_id="create_employees_table",
        databricks_conn_id="databricks_default",
        sql="create_employees.sql",
        http_path=http_path,
    )

    insert_data = DatabricksSqlOperator(
        task_id="insert_employees_data",
        databricks_conn_id="databricks_default",
        sql="insert_employees.sql",
        http_path=http_path,
    )

    end = EmptyOperator(
        task_id = "end"
    )

    start >> create_table >> insert_data >> end


databricks_employees_dag()
