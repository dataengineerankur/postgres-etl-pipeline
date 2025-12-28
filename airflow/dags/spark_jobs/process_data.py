#!/usr/bin/env python3
"""
Spark job that processes sample data.
Demonstrates missing column error in 'spark_missing_column' scenario.
"""
import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():
    parser = argparse.ArgumentParser(description="Process data with Spark")
    parser.add_argument("--scenario", default="ok", help="Test scenario")
    parser.add_argument("--out", required=True, help="Output file path")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("EnterpriseDataProcess").getOrCreate()

    # Create sample data
    data = [
        {"id": 1, "name": "Alice", "sales": 100.0},
        {"id": 2, "name": "Bob", "sales": 200.0},
        {"id": 3, "name": "Charlie", "sales": 150.0},
    ]
    df = spark.createDataFrame(data)

    # Process based on scenario
    if args.scenario == "spark_missing_column":
        # ERROR: 'revenue' column doesn't exist in the DataFrame
        # This should reference 'sales' instead
        result_df = df.select("id", "name", col("revenue").alias("total"))
    else:
        # Correct version: use the actual 'sales' column
        result_df = df.select("id", "name", col("sales").alias("total"))

    # Collect and write results
    result_data = [row.asDict() for row in result_df.collect()]
    output = {"scenario": args.scenario, "count": len(result_data), "data": result_data}

    with open(args.out, "w") as f:
        json.dump(output, f, indent=2)

    spark.stop()


if __name__ == "__main__":
    main()
