
import pendulum

from airflow.sdk import dag, task


@dag(
    dag_id="marketplace_pulse_first_dag",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 15, tz="UTC"),
    catchup=False,
    tags=["marketplace-pulse", "data-engineering"],
)
def marketplace_pulse_first_dag():

    @task
    def pipeline_start():
        print("====================================")
        print("MARKETPLACE PULSE DATA PIPELINE")
        print("====================================")
        print("Project: Brazilian E-Commerce Analytics")
        print("Dataset: Olist")
        print("Orchestrator: Apache Airflow")
        print("Status: Pipeline started successfully!")

    pipeline_start()


marketplace_pulse_first_dag()
