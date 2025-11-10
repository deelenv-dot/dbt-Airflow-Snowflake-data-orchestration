from __future__ import annotations

from datetime import datetime
from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator

# Docker image that bundles the dbt project and Snowflake profile
DOCKER_IMAGE = "deelenv/dbt-product-mart:latest"
# Path to the dbt project inside the container image
PROJECT_DIR = "/app/my_project"
# Target mart lineage selector
DBT_MODEL = "fact_product_performance"

default_args = {
    "owner": "analytics",
    "retries": 0,
}


@dag(
    dag_id="dbt_product_performance_mart",
    description="Run dbt commands for the product performance mart.",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["dbt", "olist", "product_performance"],
)
def dbt_product_performance_mart():
    """Execute core dbt commands sequentially inside the dbt Docker image."""

    # Install/resolve dbt packages before other commands
    dbt_deps = DockerOperator(
        task_id="dbt_deps",
        image=DOCKER_IMAGE,
        command=f"bash -c 'cd {PROJECT_DIR} && dbt deps'",
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode="bridge",
    )

    # Remove previous compilation artifacts to ensure clean builds
    dbt_clean = DockerOperator(
        task_id="dbt_clean",
        image=DOCKER_IMAGE,
        command=f"bash -c 'cd {PROJECT_DIR} && dbt clean'",
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode="bridge",
    )

    # Validate SQL/Jinja macros compile successfully
    dbt_compile = DockerOperator(
        task_id="dbt_compile",
        image=DOCKER_IMAGE,
        command=f"bash -c 'cd {PROJECT_DIR} && dbt compile'",
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode="bridge",
    )

    # Build mart lineage in Snowflake using the prebuilt image
    dbt_run = DockerOperator(
        task_id="dbt_run",
        image=DOCKER_IMAGE,
        command=f"bash -c 'cd {PROJECT_DIR} && dbt run --select +{DBT_MODEL}'",
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode="bridge",
    )

    # Execute schema/data tests for the targeted mart lineage
    dbt_test = DockerOperator(
        task_id="dbt_test",
        image=DOCKER_IMAGE,
        command=f"bash -c 'cd {PROJECT_DIR} && dbt test --select +{DBT_MODEL}'",
        auto_remove="success",
        mount_tmp_dir=False,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode="bridge",
    )

    dbt_clean >> dbt_deps >> dbt_compile >> dbt_run >> dbt_test


dag = dbt_product_performance_mart()
