from airflow.sdk import dag, task

@dag(
    dag_id = "xcom_dag"
)
def xcom_dag():

    @task.python
    def first_task():
        print("Producing a value via XCom")
        return "Hello from first_task"

    @task.python
    def second_task(value_from_first):
        print(f"Received from first_task: {value_from_first}")
        return f"{value_from_first} -> processed by second_task"

    @task.python
    def third_task(value_from_second):
        print(f"Received from second_task: {value_from_second}")

    first = first_task()
    second = second_task(first)
    third = third_task(second)

xcom_dag()
