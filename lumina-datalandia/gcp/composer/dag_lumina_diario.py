"""Orquestacion diaria en Cloud Composer (Apache Airflow). Plantilla NO ejecutada en un proyecto real.

01:00  bronze -> silver -> gold (Dataproc Serverless, mismos scripts PySpark del repo)
       -> controles de calidad (si falla una regla critica, no se publica)
       -> plan de recursos del dia siguiente -> aviso a operaciones
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator

PROJECT, REGION, REPO = "{{ var.value.gcp_project }}", "us-central1", "gs://{{ var.value.gcp_project }}-lumina-code"


def spark(task_id, script):
    return DataprocCreateBatchOperator(
        task_id=task_id, project_id=PROJECT, region=REGION, batch_id=f"{task_id}-{{{{ ds_nodash }}}}",
        batch={"pyspark_batch": {"main_python_file_uri": f"{REPO}/src/{script}", "python_file_uris": [f"{REPO}/src.zip"],
                                 "args": ["--fecha", "{{ ds }}"]},
               "runtime_config": {"properties": {"spark.dynamicAllocation.maxExecutors": "200"}},
               "environment_config": {"execution_config": {"service_account": f"lumina-pipelines@{PROJECT}.iam.gserviceaccount.com"}}})


with DAG("lumina_diario", start_date=datetime(2026, 1, 1), schedule="0 1 * * *", catchup=False,
         default_args={"retries": 3, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True},
         tags=["lumina", "batch"]) as dag:
    bronze = spark("bronze", "ingest/01_bronze_ingest.py")
    silver = spark("silver", "batch/02_silver_transform.py")
    gold = spark("gold_estrella", "batch/03_gold_modelo_estrella.py")
    marts = spark("gold_marts", "batch/04_gold_marts.py")
    calidad = spark("calidad", "governance/data_quality.py")
    plan = spark("plan_diario", "batch/05_plan_diario_ml.py")
    bronze >> silver >> gold >> marts >> calidad >> plan
