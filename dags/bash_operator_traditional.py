from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(
    dag_id = "bash_operator_traditional"
)
def bash_operator_traditional():

    first = BashOperator(
        task_id = "first_task",
        bash_command =  "echo 'This is the First task'"
    )

    second = BashOperator(
        task_id = "second_task",
        bash_command =  "echo 'This is the Second task'"
    )

    third = BashOperator(
        task_id = "third_task",
        bash_command =  "echo 'This is the Third task'"
    )

    first >> second >> third

bash_operator_traditional()
