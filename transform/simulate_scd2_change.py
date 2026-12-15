"""Clearly labelled SCD2 test-fixture simulation (writes to _test_scd2_* scratch tables only)."""

from __future__ import annotations

from pyspark.sql import functions as F

from ingestion.common.spark_session import get_spark_session
from transform.scd2_merge import apply_scd2_merge


def main() -> None:
    spark = get_spark_session("scd2-fixture-simulation", shuffle_partitions=2)
    target_path = "s3a://silver/_test_scd2_dim_patient"
    tracked = ["city", "state", "current_payer_id"]

    try:
        # Load 1 (2022-01-01): initial snapshot
        load1 = spark.createDataFrame(
            [
                ("P1", "Boston", "MA", "PAYER_A", "2022-01-01"),
                ("P2", "Cambridge", "MA", "PAYER_B", "2022-01-01"),
            ],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, load1, target_path, "patient_id", tracked)

        # Load 2 (2023-06-01): P1 changes payer, P2 unchanged, P3 new
        load2 = spark.createDataFrame(
            [
                ("P1", "Boston", "MA", "PAYER_C", "2023-06-01"),
                ("P2", "Cambridge", "MA", "PAYER_B", "2023-06-01"),
                ("P3", "Worcester", "MA", "PAYER_A", "2023-06-01"),
            ],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, load2, target_path, "patient_id", tracked)

        # Load 3 (late-arriving between 2022-01-01 and 2023-06-01): P1 lived in Somerville on 2022-09-01
        load3_late = spark.createDataFrame(
            [("P1", "Somerville", "MA", "PAYER_A", "2022-09-01")],
            ["patient_id", "city", "state", "current_payer_id", "effective_from"],
        )
        apply_scd2_merge(spark, load3_late, target_path, "patient_id", tracked)

        # Load 4: Rerun late batch -> idempotent (0 changes)
        rerun = apply_scd2_merge(spark, load3_late, target_path, "patient_id", tracked)
        assert rerun["inserted_or_updated"] == 0, f"Expected 0 changes on rerun, got {rerun}"

        print("=== SCD2 FIXTURE SIMULATION RESULT (_test_scd2_dim_patient) ===")
        spark.read.format("delta").load(target_path).orderBy("patient_id", "effective_from").select(
            "patient_id", "city", "current_payer_id", "effective_from", "effective_to", "is_current"
        ).show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
