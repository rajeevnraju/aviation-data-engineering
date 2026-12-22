from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator

with DAG(
    dag_id="aviation_docker_test",
    description="Test Airflow Docker integration",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["aviation", "docker", "test"]
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    test_docker = DockerOperator(
        task_id="test_docker_execution",
        image="aviation-python:1.2",
        command=[
            "python",
            "-c",
            "print('Airflow Docker execution successful')"
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="aviation-data-engineering_default",
        auto_remove="success",
        mount_tmp_dir=False,
        force_pull=False,
        do_xcom_push=False
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> test_docker >> end
