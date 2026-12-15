"""Integration tests for Phase 3 SCD Type 2 Delta MERGE (before, between, after, rerun)."""

from __future__ import annotations

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

from ingestion.common.spark_session import get_spark_session
from transform.scd2_merge import apply_scd2_merge


@pytest.mark.integration
def test_scd2_before_between_after_and_idempotent_rerun() -> None:
    spark = get_spark_session("test-silver-scd2", shuffle_partitions=2)
    target_path = "s3a://silver/_test_scd2_unit_integration"
    tracked = ["city", "state", "current_payer_id"]

    try:
        # Clean scratch table if present from prior runs
        spark.sql("SELECT 1").collect()
        import boto3, os

        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        )
        for obj in s3.list_objects_v2(Bucket="silver", Prefix="_test_scd2_unit_integration/").get(
            "Contents", []
        ):
            s3.delete_object(Bucket="silver", Key=obj["Key"])

        # 1. Initial load (2022-01-01)
        b1 = spark.createDataFrame(
            [("P1", "Boston", "MA", "PAY_A", "2022-01-01")],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, b1, target_path, "patient_id", tracked)

        # 2. Forward change (2023-06-01)
        b2 = spark.createDataFrame(
            [("P1", "Boston", "MA", "PAY_B", "2023-06-01")],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, b2, target_path, "patient_id", tracked)

        # 3. Late data BETWEEN (2022-09-01)
        b_between = spark.createDataFrame(
            [("P1", "Somerville", "MA", "PAY_A", "2022-09-01")],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, b_between, target_path, "patient_id", tracked)

        # 4. Late data BEFORE (2021-01-01)
        b_before = spark.createDataFrame(
            [("P1", "Quincy", "MA", "PAY_0", "2021-01-01")],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, b_before, target_path, "patient_id", tracked)

        # 5. Rerun the late BETWEEN batch -> must be 0 changes (idempotent)
        rerun = apply_scd2_merge(spark, b_between, target_path, "patient_id", tracked)
        assert rerun["inserted_or_updated"] == 0

        df = spark.read.format("delta").load(target_path).orderBy("effective_from")
        rows = df.collect()
        assert len(rows) == 4

        # Exactly 1 is_current=true per business key
        current_rows = [r for r in rows if r["is_current"]]
        assert len(current_rows) == 1
        assert str(current_rows[0]["effective_from"]) == "2023-06-01"
        assert str(current_rows[0]["effective_to"]) == "9999-12-31"

        # No overlapping date ranges: each row's effective_to == next row's effective_from
        for i in range(len(rows) - 1):
            assert rows[i]["effective_from"] < rows[i]["effective_to"]
            assert rows[i]["effective_to"] == rows[i + 1]["effective_from"]
    finally:
        spark.stop()
