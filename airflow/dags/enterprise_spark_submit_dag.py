from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator


def run_spark_submit(**context: Any) -> str:
    """
    Simulates enterprise Spark job submission via Docker.
    Tests scenario-based failure injection for Spark missing column errors.
    """
    run_id = context["dag_run"].run_id
    scenario = str((context["dag_run"].conf or {}).get("scenario", "default"))
    
    # Create output directory
    out_dir = f"/opt/airflow/data/spark_runs/{run_id}"
    os.makedirs(out_dir, exist_ok=True)
    out_fp = f"{out_dir}/output.json"
    
    # Mock Spark script content based on scenario
    script_dir = f"{out_dir}/scripts"
    os.makedirs(script_dir, exist_ok=True)
    script_path = f"{script_dir}/job.py"
    
    if scenario == "spark_missing_column":
        # Script that references a missing column
        script_content = """
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test").getOrCreate()
df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
# This will fail - trying to select non-existent column
result = df.select("id", "name", "missing_column")
result.write.json(sys.argv[2] if len(sys.argv) > 2 else "/tmp/out")
spark.stop()
"""
    else:
        # Default: simple successful job
        script_content = """
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test").getOrCreate()
df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
df.write.json(sys.argv[2] if len(sys.argv) > 2 else "/tmp/out")
spark.stop()
"""
    
    with open(script_path, "w") as f:
        f.write(script_content)
    
    # Use corrected Spark image version (3.5 instead of 3.5.1)
    cmd = [
        "docker", "run", "--rm",
        "-v", f"{script_dir}:/work/scripts",
        "-v", f"{out_dir}:/work/out",
        "bitnami/spark:3.5",
        "spark-submit",
        "--master", "local[1]",
        "/work/scripts/job.py",
        scenario,
        "--out",
        f"/work/out/{os.path.basename(out_fp)}",
    ]

    p = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if p.returncode != 0:
        tail = ((p.stdout or "") + "\n" + (p.stderr or ""))[-4000:]
        raise RuntimeError(f"spark-submit failed (scenario={scenario})\n{tail}")
    
    return out_fp


with DAG(
    dag_id="enterprise_spark_submit_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "validation", "retries": 0, "retry_delay": timedelta(seconds=5)},
    description="Enterprise Spark job validation: tests spark-submit scenarios including missing column errors.",
) as dag:
    spark_task = PythonOperator(
        task_id="spark_submit_job",
        python_callable=run_spark_submit,
    )
