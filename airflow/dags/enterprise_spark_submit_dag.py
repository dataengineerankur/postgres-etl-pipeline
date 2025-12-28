from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_spark_submit(**context) -> None:
    """
    Run a Spark job via spark-submit using Docker.
    Scenario 'spark_missing_column' demonstrates a column reference error.
    """
    scenario = context["dag_run"].conf.get("scenario", "ok")
    run_id = context["dag_run"].run_id
    
    # Prepare output directory
    data_base = os.getenv("ARDOA_DATA_BASE", "/opt/airflow/data")
    out_dir = f"{data_base}/spark_runs/{run_id}"
    os.makedirs(out_dir, exist_ok=True)
    out_fp = os.path.join(out_dir, "result.json")

    # Path to Spark job script
    job_script = "/opt/airflow/dags/spark_jobs/process_data.py"
    
    # Use bitnami/spark:3.5 (3.5.1 doesn't exist, use 3.5)
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{os.path.dirname(job_script)}:/work/jobs:ro",
        "-v", f"{out_dir}:/work/out:rw",
        "bitnami/spark:3.5",
        "spark-submit",
        "--master", "local[2]",
        "/work/jobs/process_data.py",
        "--scenario",
        scenario,
        "--out",
        f"/work/out/{os.path.basename(out_fp)}",
    ]

    p = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if p.returncode != 0:
        tail = ((p.stdout or "") + "\n" + (p.stderr or ""))[-4000:]
        raise RuntimeError(f"spark-submit failed (scenario={scenario})\n{tail}")


with DAG(
    dag_id="enterprise_spark_submit_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "validation", "retries": 0, "retry_delay": timedelta(seconds=5)},
    description="Validation DAG for Spark job scenarios (missing column, etc.)",
    tags=["validation", "spark"],
) as dag:
    spark_task = PythonOperator(
        task_id="spark_submit_job",
        python_callable=run_spark_submit,
    )
