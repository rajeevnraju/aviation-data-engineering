from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount


PROJECT_DIR = "/home/rajeev/aviation-data-engineering"

PARTS_DIR = f"{PROJECT_DIR}/aircraft_parts"

NETWORK = "aviation-data-engineering_default"

PYTHON_IMAGE = "aviation-python:1.2"

SPARK_IMAGE = (
    "apache/spark:3.5.5-scala2.12-java17-python3-ubuntu"
)

MONGO_PACKAGE = (
    "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1"
)

KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
)

ENVIRONMENT = {
    "MONGO_URI":
        "mongodb://admin:aviation123@mongodb:27017/?authSource=admin",

    "POSTGRES_URI":
        "postgresql://aviation_user:aviation123@postgres:5432/aviation_source",

    "INVENTORY_API_URL":
        "http://aircraft-parts-api:5001/api/aircraft-parts/inventory"
}


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}


with DAG(
    dag_id="aircraft_parts_etl_pipeline",
    description="Aircraft parts batch and streaming analytics",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["aviation", "mongodb", "kafka", "pyspark"]
) as dag:


    # Reusable Python Docker task

    def python_task(task_id, script):

        return DockerOperator(
            task_id=task_id,
            image=PYTHON_IMAGE,
            command=[
                "python",
                "-u",
                f"/app/aircraft_parts/scripts/{script}"
            ],
            environment=ENVIRONMENT,
            docker_url="unix://var/run/docker.sock",
            network_mode=NETWORK,
            auto_remove="success",
            mount_tmp_dir=False,
            force_pull=False,
            do_xcom_push=False,
            mounts=[
                Mount(
                    source=PARTS_DIR,
                    target="/app/aircraft_parts",
                    type="bind"
                )
            ]
        )


    # Reusable PySpark Docker task

    def spark_task(task_id, script, package):

        return DockerOperator(
            task_id=task_id,
            image=SPARK_IMAGE,
            entrypoint="/opt/spark/bin/spark-submit",
            command=[
                "--master", "local[2]",
                "--driver-memory", "1g",
                "--conf", "spark.ui.enabled=false",
                "--conf",
                "spark.jars.ivy=/opt/spark/ivy-cache",
                "--packages", package,
                f"/app/scripts/{script}"
            ],
            environment=ENVIRONMENT,
            docker_url="unix://var/run/docker.sock",
            network_mode=NETWORK,
            auto_remove="success",
            mount_tmp_dir=False,
            force_pull=False,
            do_xcom_push=False,
            mounts=[
                Mount(
                    source=f"{PARTS_DIR}/scripts",
                    target="/app/scripts",
                    type="bind",
                    read_only=True
                ),
                Mount(
                    source=f"{PARTS_DIR}/data",
                    target="/app/data",
                    type="bind"
                ),
                Mount(
                    source=f"{PARTS_DIR}/checkpoints",
                    target="/app/checkpoints",
                    type="bind"
                ),
                Mount(
                    source=f"{PROJECT_DIR}/spark/ivy-cache",
                    target="/opt/spark/ivy-cache",
                    type="bind"
                )
            ]
        )


    # Pipeline tasks

    start = EmptyOperator(
        task_id="start_pipeline"
    )

    load_master = python_task(
        "load_parts_master",
        "load_parts_master.py"
    )

    load_pricing = python_task(
        "load_historical_pricing",
        "load_parts_pricing.py"
    )

    load_sales = python_task(
        "load_postgres_sales",
        "load_sales_orders.py"
    )

    load_inventory = python_task(
        "load_rest_inventory",
        "load_inventory.py"
    )

    process_kafka = spark_task(
        "process_kafka_events",
        "stream_parts_events.py",
        KAFKA_PACKAGE
    )

    wait_for_sink = python_task(
        "wait_for_mongodb_sink",
        "wait_for_parts_sink.py"
    )

    sales_analytics = spark_task(
        "sales_pricing_analytics",
        "parts_sales_analytics.py",
        MONGO_PACKAGE
    )

    inventory_analytics = spark_task(
        "inventory_streaming_analytics",
        "parts_inventory_stream_analytics.py",
        MONGO_PACKAGE
    )

    forecasting = spark_task(
        "demand_forecasting",
        "parts_demand_forecasting.py",
        MONGO_PACKAGE
    )

    data_quality = python_task(
        "data_quality_validation",
        "validate_parts_pipeline.py"
    )

    end = EmptyOperator(
        task_id="end_pipeline"
    )


    # Task dependencies

    start >> [load_master, process_kafka]

    load_master >> [
        load_pricing,
        load_sales,
        load_inventory
    ]

    [
        load_pricing,
        load_sales,
        load_inventory,
        process_kafka
    ] >> wait_for_sink

    wait_for_sink >> sales_analytics

    sales_analytics >> inventory_analytics

    inventory_analytics >> forecasting

    forecasting >> data_quality >> end

