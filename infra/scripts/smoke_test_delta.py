"""Phase 1 Smoke Test: Verify PySpark writes and reads a Delta table in MinIO."""

import os
from pyspark.sql import SparkSession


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

    print(f"Writing {df.count()} rows to {target_path} (Delta)...")
    df.write.format("delta").mode("overwrite").save(target_path)

    print(f"Reading back from {target_path}...")
    read_df = spark.read.format("delta").load(target_path)
    read_df.show(truncate=False)

    row_count = read_df.count()
    assert row_count == 3, f"Expected 3 rows, got {row_count}"
    print(f"SMOKE TEST PASSED: Verified {row_count} rows in Delta table at {target_path}")
    spark.stop()


if __name__ == "__main__":
    main()
