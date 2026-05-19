from airflow.sdk import dag, task
from airflow.operators.empty import EmptyOperator

@dag(
    dag_id = "testing_dag",
    tags = ["testing"]
)
def testing_dag():

    start = EmptyOperator(
        task_id = "start"
    )

    @task.python
    def first_task():
        print("This is the first task")
        return "Value from the first task"
    
    @task.python
    def second_task(value_from_first_task):
        print("This is the second task")
        print(f"{value_from_first_task}, processed by second task")

    @task.python
    def third_task():
        print("This is the third task")

    end = EmptyOperator(
        task_id = "end"
    )

    first = first_task()
    second = second_task(first)
    third = third_task()

    start >> first >> second >> third >> end

testing_dag()