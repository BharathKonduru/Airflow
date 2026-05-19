from airflow.sdk import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import random

@dag(
    dag_id = "branches"
)
def branches():

    start = EmptyOperator(task_id="start")

    # 1. Decider: evaluates a condition and returns the task_id of the branch to follow
    @task.branch
    def decider():
        value = random.randint(1, 100)
        print(f"Generated value: {value}")
        if value > 50:
            return "high_value_task"
        else:
            return "low_value_task"

    # 2. Conditional Branching: only one of these runs based on the decider's choice
    @task.python
    def high_value_task():
        print("Value was HIGH (> 50) — executing high value branch")

    @task.python
    def low_value_task():
        print("Value was LOW (<= 50) — executing low value branch")

    # 3. Skipping Tasks: end task uses NONE_FAILED_MIN_ONE_SUCCESS so it runs
    #    even when one branch is skipped
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    branch = decider()
    high = high_value_task()
    low = low_value_task()

    start >> branch >> [high, low] >> end

branches()
