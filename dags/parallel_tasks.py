from airflow.sdk import dag, task
from airflow.operators.empty import EmptyOperator

@dag(
    dag_id = "parallel_tasks"
)
def parallel_tasks():

    start = EmptyOperator(task_id="start")

    @task.python
    def first_task():
        print("This is the first task")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

    end = EmptyOperator(task_id="end")

    first = first_task()
    second = second_task()
    third = third_task()

    start >> [first, second, third] >> end

parallel_tasks()
