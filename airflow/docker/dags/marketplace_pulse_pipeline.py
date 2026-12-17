
import os
import sys
import subprocess
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task


PROJECT_DIR = "/opt/marketplace-pulse"
PYSPARK_DIR = os.path.join(PROJECT_DIR, "pyspark")


def execute_script(script_name):
    script_path = os.path.join(PYSPARK_DIR, script_name)

    env = os.environ.copy()
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable

    print(f"Starting: {script_name}")
    print(f"Script path: {script_path}")

    subprocess.run(
        [sys.executable, script_path],
        cwd=PROJECT_DIR,
        env=env,
        check=True
    )

    print(f"Completed successfully: {script_name}")


@dag(
    dag_id="marketplace_pulse_pipeline",
    description="End-to-end Marketplace Pulse data engineering pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 15, tz="UTC"),
    catchup=False,
    default_args={
        "owner": "marketplace-pulse",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["data-engineering", "pyspark", "marketplace-pulse"],
)
def marketplace_pulse_pipeline():

    @task
    def clean_orders():
        execute_script("clean_orders.py")

    @task
    def validate_silver():
        execute_script("validate_silver.py")

    @task
    def build_seller_performance():
        execute_script("build_seller_performance.py")

    @task
    def build_regional_performance():
        execute_script("build_regional_performance.py")

    @task
    def build_customer_analytics():
        execute_script("build_customer_analytics.py")

    @task
    def build_order_fact():
        execute_script("build_order_fact.py")

    @task
    def build_order_payments():
        execute_script("build_order_payments.py")

    silver = clean_orders()
    validation = validate_silver()

    sellers = build_seller_performance()
    regions = build_regional_performance()
    customers = build_customer_analytics()
    order_fact = build_order_fact()
    payments = build_order_payments()

    silver >> validation
    validation >> [sellers, regions, customers, order_fact, payments]


marketplace_pulse_pipeline()
