from airflow.sdk import dag, task

# Cron expression format:
# ┌─ minute     (0-59)
# │ ┌─ hour      (0-23)
# │ │ ┌─ day of month (1-31)
# │ │ │ ┌─ month      (1-12)
# │ │ │ │ ┌─ day of week  (0-6, Sun=0)
# │ │ │ │ │
# * * * * *
#
# Examples used below:
# "0 9 * * *"       - every day at 09:00
# "0 9 * * 1-5"     - weekdays at 09:00
# "0 0 1 * *"       - first day of every month at midnight
# "*/30 * * * *"    - every 30 minutes

@dag(
    dag_id = "schedule_cron",
    schedule = "0 9 * * 1-5",  # weekdays at 09:00
    catchup = False
)
def schedule_cron():

    @task.python
    def first_task():
        print("Running on a cron schedule: weekdays at 09:00")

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

schedule_cron()
