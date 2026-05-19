from airflow.sdk import dag, task

@dag(
    dag_id = "xcom_kwargs"
)
def xcom_kwargs():

    @task.python
    def first_task(**kwargs):
        ti = kwargs["ti"]
        ti.xcom_push(key="first_value", value="Hello from first_task")
        ti.xcom_push(key="first_number", value=42)
        print("Pushed two XCom values")

    @task.python
    def second_task(**kwargs):
        ti = kwargs["ti"]
        value = ti.xcom_pull(task_ids="first_task", key="first_value")
        number = ti.xcom_pull(task_ids="first_task", key="first_number")
        print(f"Pulled from first_task -> first_value: {value}, first_number: {number}")
        ti.xcom_push(key="second_value", value=f"{value} | number doubled: {number * 2}")

    @task.python
    def third_task(**kwargs):
        ti = kwargs["ti"]
        value = ti.xcom_pull(task_ids="second_task", key="second_value")
        print(f"Pulled from second_task -> second_value: {value}")

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

xcom_kwargs()
