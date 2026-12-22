from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

PROJECT_DIR = "/home/rajeev/aviation-data-engineering"

NETWORK = "aviation-data-engineering_default"

PYTHON_IMAGE = "aviation-python:1.2"

SPARK_IMAGE = "apache/spark:3.5.5-scala2.12-java17-python3-ubuntu"

MONGO_URI = "mongodb://admin:aviation123@mongodb:27017/?authSource=admin"

POSTGRES_URI = "postgresql://aviation_user:aviation123@postgres:5432/aviation_source"

API_URL = "http://aviation-api:5000/api/flight-pricing"

default_args = {
    "owner": "aviation",
    "retries": 1,
    "retry_delay": timedelta(minutes=1)
}

docker_config = {
    "docker_url": "unix://var/run/docker.sock",
    "network_mode": NETWORK,
    "auto_remove": "success",
    "mount_tmp_dir": False,
    "force_pull": False,
    "do_xcom_push": False
}

scripts_mount = Mount(
    source=f"{PROJECT_DIR}/scripts",
    target="/app/scripts",
    type="bind",
    read_only=True
)

data_read_mount = Mount(
    source=f"{PROJECT_DIR}/data",
    target="/app/data",
    type="bind",
    read_only=True
)

data_write_mount = Mount(
    source=f"{PROJECT_DIR}/data",
    target="/app/data",
    type="bind"
)

ivy_mount = Mount(
    source=f"{PROJECT_DIR}/spark/ivy-cache",
    target="/opt/spark/ivy-cache",
    type="bind"
)

with DAG(
    dag_id="aviation_etl_pipeline",
    description="End-to-end Aviation Pricing Analytics Pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["aviation", "mongodb", "pyspark", "etl"]
) as dag:

    start = EmptyOperator(task_id="start")

    load_json = DockerOperator(
        task_id="load_json_to_mongodb",
        image=PYTHON_IMAGE,
        command=["python", "/app/scripts/load_json_to_mongodb.py"],
        working_dir="/app",
        environment={
            "MONGO_URI": MONGO_URI
        },
        mounts=[scripts_mount, data_read_mount],
        **docker_config
    )

    load_api = DockerOperator(
        task_id="load_api_to_mongodb",
        image=PYTHON_IMAGE,
        command=["python", "/app/scripts/load_api_to_mongodb.py"],
        working_dir="/app",
        environment={
            "MONGO_URI": MONGO_URI,
            "API_URL": API_URL
        },
        mounts=[scripts_mount],
        **docker_config
    )

    load_postgres = DockerOperator(
        task_id="load_postgres_to_mongodb",
        image=PYTHON_IMAGE,
        command=["python", "/app/scripts/load_postgres_to_mongodb.py"],
        working_dir="/app",
        environment={
            "MONGO_URI": MONGO_URI,
            "POSTGRES_URI": POSTGRES_URI
        },
        mounts=[scripts_mount],
        **docker_config
    )

    spark_analytics = DockerOperator(
        task_id="spark_analytics_and_csv_export",
        image=SPARK_IMAGE,
        entrypoint="/opt/spark/bin/spark-submit",
        command=[
            "--master", "local[2]",
            "--driver-memory", "1g",
            "--conf", "spark.ui.enabled=false",
            "--conf", "spark.jars.ivy=/opt/spark/ivy-cache",
            "--packages",
            "org.mongodb.spark:mongo-spark-connector_2.12:10.4.1",
            "/app/scripts/spark_export_csv.py"
        ],
        environment={
            "MONGO_URI": MONGO_URI
        },
        mounts=[
            scripts_mount,
            data_write_mount,
            ivy_mount
        ],
        **docker_config
    )

    validate_data = DockerOperator(
        task_id="validate_data_quality",
        image=PYTHON_IMAGE,
        command=["python", "/app/scripts/validate_csv.py"],
        working_dir="/app",
        mounts=[scripts_mount, data_read_mount],
        **docker_config
    )

    end = EmptyOperator(task_id="end")

    start >> [load_json, load_api, load_postgres]

    [load_json, load_api, load_postgres] >> spark_analytics

    spark_analytics >> validate_data >> end
