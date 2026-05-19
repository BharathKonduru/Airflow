from airflow.sdk import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
import pendulum

# Incremental DAGs process only the data within each scheduled interval
# instead of reprocessing everything from scratch every run.
#
# Airflow provides two context variables for this:
#   data_interval_start → beginning of the current interval
#   data_interval_end   → end of the current interval (equals the logical date)

@dag(
    dag_id = "incremental_dag",
    schedule = "@daily",
    start_date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup = False
)
def incremental_dag():

    start = EmptyOperator(task_id="start")

    @task.python
    def extract(**kwargs):
        interval_start = kwargs["data_interval_start"]
        interval_end = kwargs["data_interval_end"]
        print(f"Extracting records from {interval_start} to {interval_end}")
        # In a real pipeline: query WHERE created_at BETWEEN interval_start AND interval_end
        return {"interval_start": str(interval_start), "interval_end": str(interval_end)}

    @task.python
    def transform(extracted_data):
        interval_start = extracted_data["interval_start"]
        interval_end = extracted_data["interval_end"]
        print(f"Transforming incremental data for interval: {interval_start} → {interval_end}")
        return {"records_processed": 100, "interval": f"{interval_start} to {interval_end}"}

    @task.python
    def load(transformed_data):
        print(f"Loading {transformed_data['records_processed']} records into the target")
        print(f"Interval covered: {transformed_data['interval']}")

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
    )

    extracted = extract()
    transformed = transform(extracted)
    loaded = load(transformed)

    start >> extracted
    loaded >> end

incremental_dag()
