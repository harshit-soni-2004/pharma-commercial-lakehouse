"""Ingest Synthea CSVs into Bronze Delta tables with explicit schemas and idempotent MERGE."""

from __future__ import annotations

import csv
import uuid
from pathlib import Path

from ingestion.common.config import (
    build_string_struct_type,
    load_pipeline_config,
    load_schemas_config,
)
from ingestion.common.logging_utils import get_logger, log_event
from ingestion.common.metadata import add_bronze_metadata, merge_into_bronze
from ingestion.common.spark_session import get_spark_session

logger = get_logger("synthea.ingest")


def validate_csv_header(csv_path: Path, expected_columns: list[str]) -> None:
    """Validate CSV header matches expected schema exactly; fail loudly on mismatch."""
    if not csv_path.exists():
        raise FileNotFoundError(f"Expected Synthea CSV not found: {csv_path}")
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        try:
            actual_header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file is empty: {csv_path}") from exc

    if actual_header != expected_columns:
        raise ValueError(
            f"Header mismatch in {csv_path.name}: expected={expected_columns}, actual={actual_header}"
        )


def main() -> None:
    pipeline_cfg = load_pipeline_config()
    schemas_cfg = load_schemas_config()["bronze_tables"]

    bronze_bucket = pipeline_cfg["storage"]["bronze_bucket"].rstrip("/")
    synthea_cfg = pipeline_cfg["ingestion"]["synthea"]
    csv_dir = Path(synthea_cfg["csv_dir"])
    tables: list[str] = synthea_cfg["tables"]

    spark_cfg = pipeline_cfg.get("spark", {})
    spark = get_spark_session(
        app_name="bronze-synthea-ingest",
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        max_partition_bytes=str(spark_cfg.get("max_partition_bytes", "32m")),
    )

    batch_id = str(uuid.uuid4())
    summary: dict[str, dict[str, int]] = {}

    try:
        for table_suffix in tables:
            table_key = f"synthea_{table_suffix}"
            table_schema_cfg = schemas_cfg[table_key]
            expected_cols: list[str] = table_schema_cfg["columns"]
            csv_path = csv_dir / table_schema_cfg["source_file"]

            validate_csv_header(csv_path, expected_cols)
            explicit_schema = build_string_struct_type(expected_cols)

            raw_df = (
                spark.read.option("header", "true")
                .option("inferSchema", "false")
                .option("mode", "FAILFAST")
                .schema(explicit_schema)
                .csv(str(csv_path))
            )

            enriched_df = add_bronze_metadata(
                raw_df,
                source_file=csv_path.name,
                data_columns=expected_cols,
                batch_id=batch_id,
            )

            target_path = f"{bronze_bucket}/{table_key}"
            stats = merge_into_bronze(spark, enriched_df, target_path)
            summary[table_key] = stats
            log_event(
                logger,
                "Ingested Synthea table to Bronze",
                table=table_key,
                target_path=target_path,
                batch_id=batch_id,
                **stats,
            )

        log_event(logger, "Synthea Bronze ingestion complete", summary=summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
