"""Phase 1 Smoke Test: Verify PySpark writes/reads a Delta table in MinIO and _delta_log exists."""

import os
import boto3
from pyspark.sql import SparkSession


def verify_delta_log() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name="us-east-1",
    )
    resp = s3.list_objects_v2(Bucket="bronze", Prefix="_smoke_test/_delta_log/")
    keys = [obj["Key"] for obj in resp.get("Contents", [])]
    assert len(keys) > 0, "Expected _delta_log objects in s3://bronze/_smoke_test/_delta_log/"
    print(f"Verified _delta_log objects in MinIO (bronze): {keys}")


def main() -> None:
    master = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    spark = (
        SparkSession.builder.appName("phase1-delta-smoke-test")
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    target_path = "s3a://bronze/_smoke_test"
    data = [
        (1, "synthea", "ok"),
        (2, "cms_part_d", "ok"),
        (3, "openfda_faers", "ok"),
    ]
    df = spark.createDataFrame(data, ["id", "source", "status"])
    write_count = df.count()

    print(f"Writing {write_count} rows to {target_path} (Delta)...")
    df.write.format("delta").mode("overwrite").save(target_path)

    print(f"Reading back from {target_path}...")
    read_df = spark.read.format("delta").load(target_path)
    read_df.show(truncate=False)

    read_count = read_df.count()
    assert read_count == write_count, f"Expected {write_count} rows, got {read_count}"
    verify_delta_log()
    print(f"SMOKE TEST PASSED: wrote={write_count}, read={read_count} in Delta table at {target_path}")
    spark.stop()


if __name__ == "__main__":
    main()
