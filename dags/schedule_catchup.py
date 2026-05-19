from airflow.sdk import dag, task
import pendulum

# catchup=True  → Airflow backfills all missed runs between start_date and now
# catchup=False → Airflow only schedules runs going forward from now

@dag(
    dag_id = "schedule_catchup_enabled",
    schedule = "@daily",
    start_date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup = True   # will backfill all missed daily runs since 2025-01-01
)
def schedule_catchup_enabled():

    @task.python
    def first_task():
        print("Catchup enabled — this task runs for every missed schedule interval")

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

schedule_catchup_enabled()


@dag(
    dag_id = "schedule_catchup_disabled",
    schedule = "@daily",
    start_date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup = False  # ignores missed runs, only schedules from now onward
)
def schedule_catchup_disabled():

    @task.python
    def first_task():
        print("Catchup disabled — only future scheduled runs will execute")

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

schedule_catchup_disabled()
