"""Integration test: verify Bronze Delta MERGE idempotency against MinIO."""

from __future__ import annotations

import uuid
from pathlib import Path

import pytest

from ingestion.common.config import build_string_struct_type, load_schemas_config
from ingestion.common.metadata import add_bronze_metadata, merge_into_bronze
from ingestion.common.spark_session import get_spark_session


@pytest.mark.integration
def test_bronze_double_ingest_zero_duplicates() -> None:
    csv_path = Path("/app/data/synthea/output/csv/patients.csv")
    if not csv_path.exists():
        pytest.skip("Synthea patients.csv not present")

    cols = load_schemas_config()["bronze_tables"]["synthea_patients"]["columns"]
    schema = build_string_struct_type(cols)
    target_path = "s3a://bronze/_test_idempotency"

    spark = get_spark_session("test-bronze-idempotency", shuffle_partitions=2)
    try:
        sample_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .schema(schema)
            .csv(str(csv_path))
            .limit(20)
        )

        run1_df = add_bronze_metadata(sample_df, "patients.csv", cols, str(uuid.uuid4()))
        stats1 = merge_into_bronze(spark, run1_df, target_path)
        assert stats1["total_after"] == 20

        run2_df = add_bronze_metadata(sample_df, "patients.csv", cols, str(uuid.uuid4()))
        stats2 = merge_into_bronze(spark, run2_df, target_path)
        assert stats2["inserted"] == 0
        assert stats2["total_after"] == 20
    finally:
        spark.stop()


if __name__ == "__main__":
    test_bronze_double_ingest_zero_duplicates()
    print("INTEGRATION TEST PASSED: double-ingest produced 0 duplicates (20 rows)")
