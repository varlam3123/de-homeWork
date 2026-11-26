from datetime import datetime

from airflow import DAG
from airflow.providers.apache.hdfs.sensors.web_hdfs import WebHdfsSensor
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


DATE = "{{ ds }}"


with DAG(
    "research_pipeline",
    start_date=datetime(2020, 11, 1),
    schedule="0 6 * * *",
    catchup=True,
    max_active_runs=1,
    tags=["spark", "postgres"],
):
    wait_for_operation_data = WebHdfsSensor(
        task_id="wait_for_operation_data",
        filepath=f"/SchemaBank/Operation/DateOp={DATE}",
        webhdfs_conn_id="webhdfs_default",
        mode="reschedule",
        poke_interval=30,
        timeout=600
    )

    wait_for_rate_data = WebHdfsSensor(
        task_id="wait_for_rate_data",
        filepath=f"/SchemaBank/Rate/_SUCCESS",
        webhdfs_conn_id="webhdfs_default",
        mode="reschedule",
        poke_interval=30,
        timeout=600
    )

    wait_for_account_data = WebHdfsSensor(
        task_id="wait_for_account_data",
        filepath=f"/SchemaBank/Account/DateOpen={DATE}",
        webhdfs_conn_id="webhdfs_default",
        mode="reschedule",
        poke_interval=30,
        timeout=600
    )

    wait_for_client_data = WebHdfsSensor(
        task_id="wait_for_client_data",
        filepath=f"/SchemaBank/Client/RegisterDate={DATE}",
        webhdfs_conn_id="webhdfs_default",
        mode="reschedule",
        poke_interval=30,
        timeout=600
    )

    run_python_research = SparkSubmitOperator(
        task_id="run_python_research",
        application="/opt/airflow/project/src/pipeline.py",
        application_args=["--date", DATE],
        conn_id="spark_default",
        verbose=True,
        conf={"spark.master": "spark://spark-master:7077", "spark.jars.packages": "org.postgresql:postgresql:42.7.3"},
        env_vars={
            "PGHOST": "{{ conn.research_postgres.host }}",
            "PGPORT": "{{ conn.research_postgres.port }}",
            "PGDATABASE": "{{ conn.research_postgres.schema }}",
            "PGUSER": "{{ conn.research_postgres.login }}",
            "PGPASSWORD": "{{ conn.research_postgres.password }}",
            "SPARK_MASTER": "spark://spark-master:7077",
        },

    )
    [wait_for_operation_data, wait_for_rate_data, wait_for_account_data, wait_for_client_data] >> run_python_research
