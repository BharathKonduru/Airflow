from airflow.sdk import dag, task, Asset
from airflow.operators.empty import EmptyOperator

# Event-driven scheduling using Assets (formerly Datasets in Airflow 2.x).
# The producer DAG updates an Asset; the consumer DAG is triggered automatically
# whenever that Asset is updated — no cron schedule needed on the consumer.

raw_data_asset = Asset("s3://my-bucket/raw-data")
processed_data_asset = Asset("s3://my-bucket/processed-data")


# ── Producer DAG ────────────────────────────────────────────────────────────
# Runs on a cron schedule and writes/updates the raw_data_asset.

@dag(
    dag_id = "events_producer",
    schedule = "@daily",
    catchup = False
)
def events_producer():

    start = EmptyOperator(task_id="start")

    @task.python(outlets=[raw_data_asset])
    def produce_raw_data():
        print("Fetching data from source and writing to s3://my-bucket/raw-data")
        print("Asset 'raw_data_asset' is now marked as updated")

    end = EmptyOperator(task_id="end")

    start >> produce_raw_data() >> end

events_producer()


# ── Consumer DAG ─────────────────────────────────────────────────────────────
# Triggered automatically when raw_data_asset is updated by the producer.
# No fixed schedule — it reacts to the event.

@dag(
    dag_id = "events_consumer",
    schedule = [raw_data_asset],   # triggered by the asset update event
    catchup = False
)
def events_consumer():

    start = EmptyOperator(task_id="start")

    @task.python(outlets=[processed_data_asset])
    def process_data():
        print("raw_data_asset was updated — starting processing")
        print("Reading from s3://my-bucket/raw-data")
        print("Writing processed output to s3://my-bucket/processed-data")

    @task.python
    def notify():
        print("Processing complete — downstream systems can now consume processed_data_asset")

    end = EmptyOperator(task_id="end")

    start >> process_data() >> notify() >> end

events_consumer()
