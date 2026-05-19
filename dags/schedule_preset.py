from airflow.sdk import dag, task

# Airflow preset schedule strings:
# @once      - run exactly once
# @hourly    - run every hour       (0 * * * *)
# @daily     - run every day        (0 0 * * *)
# @weekly    - run every week       (0 0 * * 0)
# @monthly   - run every month      (0 0 1 * *)
# @yearly    - run every year       (0 0 1 1 *)

@dag(
    dag_id = "schedule_preset",
    schedule = "@daily",
    catchup = False
)
def schedule_preset():

    @task.python
    def first_task():
        print("Running on a @daily preset schedule")

    @task.python
    def second_task():
        print("This is the second task")

    @task.python
    def third_task():
        print("This is the third task")

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

schedule_preset()
