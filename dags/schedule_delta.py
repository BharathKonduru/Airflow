from airflow.sdk import dag, task
from datetime import timedelta
import pendulum

# timedelta lets you define schedules in plain Python durations
# instead of cron expressions or presets.
#
# Examples:
# timedelta(hours=6)   - every 6 hours
# timedelta(days=2)    - every 2 days
# timedelta(weeks=1)   - every week

@dag(
    dag_id = "schedule_delta",
    schedule = timedelta(hours=6),   # run every 6 hours
    start_date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup = False
)
def schedule_delta():

    @task.python
    def first_task():
        print("Running on a timedelta schedule: every 6 hours")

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

schedule_delta()
