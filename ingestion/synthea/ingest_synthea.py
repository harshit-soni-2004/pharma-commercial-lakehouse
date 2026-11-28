"""Ingest Synthea CSVs into Bronze Delta tables with explicit schemas, chunking, and left-anti append."""

from __future__ import annotations

import argparse
import csv
import tempfile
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


def iter_csv_chunks(csv_path: Path, chunk_rows: int, tmp_dir: Path):
    """Yield temporary chunk CSV files of at most `chunk_rows` rows (0 = no chunking)."""
    if chunk_rows <= 0:
        yield csv_path
        return

    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        header_line = fh.readline()
        if not header_line:
            return
        chunk_idx = 0
        while True:
            lines = []
            for _ in range(chunk_rows):
                line = fh.readline()
                if not line:
                    break
                lines.append(line)
            if not lines:
                break
            chunk_idx += 1
            chunk_path = tmp_dir / f"{csv_path.stem}_chunk_{chunk_idx}.csv"
            with chunk_path.open("w", encoding="utf-8", newline="") as out_fh:
                out_fh.write(header_line)
                out_fh.writelines(lines)
            yield chunk_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest Synthea CSVs to Bronze Delta")
    parser.add_argument(
        "--tables",
        nargs="*",
        default=None,
        help="Optional subset of Synthea table suffixes (e.g. claims)",
    )
    parser.add_argument(
        "--target-prefix",
        default="",
        help="Optional target table name prefix (e.g. _profile_ for scratch profiling)",
    )
    args = parser.parse_args()

    pipeline_cfg = load_pipeline_config()
    schemas_cfg = load_schemas_config()["bronze_tables"]

    bronze_bucket = pipeline_cfg["storage"]["bronze_bucket"].rstrip("/")
    synthea_cfg = pipeline_cfg["ingestion"]["synthea"]
    csv_dir = Path(synthea_cfg["csv_dir"])
    tables: list[str] = args.tables or synthea_cfg["tables"]
    chunk_size = int(synthea_cfg.get("chunk_size", 100000))
    chunk_tables = set(synthea_cfg.get("chunk_tables", ["claims", "encounters"]))

    spark_cfg = pipeline_cfg.get("spark", {})
    spark = get_spark_session(
        app_name="bronze-synthea-ingest",
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        max_partition_bytes=str(spark_cfg.get("max_partition_bytes", "32m")),
    )

    batch_id = str(uuid.uuid4())
    summary: dict[str, dict[str, int]] = {}

    try:
        Path("/app/data/synthea").mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir="/app/data/synthea", prefix="_tmp_chunks_") as tmp_str:
            tmp_dir = Path(tmp_str)
            for table_suffix in tables:
                table_key = f"synthea_{table_suffix}"
                table_schema_cfg = schemas_cfg[table_key]
                expected_cols: list[str] = table_schema_cfg["columns"]
                csv_path = csv_dir / table_schema_cfg["source_file"]

                validate_csv_header(csv_path, expected_cols)
                explicit_schema = build_string_struct_type(expected_cols)
                target_name = f"{args.target_prefix}{table_key}"
                target_path = f"{bronze_bucket}/{target_name}"

                rows_per_chunk = chunk_size if table_suffix in chunk_tables else 0
                total_inserted = 0
                total_incoming = 0
                total_after = 0

                for chunk_path in iter_csv_chunks(csv_path, rows_per_chunk, tmp_dir):
                    raw_df = (
                        spark.read.option("header", "true")
                        .option("inferSchema", "false")
                        .option("mode", "FAILFAST")
                        .schema(explicit_schema)
                        .csv(str(chunk_path))
                    )
                    enriched_df = add_bronze_metadata(
                        raw_df,
                        source_file=csv_path.name,
                        data_columns=expected_cols,
                        batch_id=batch_id,
                    )
                    stats = merge_into_bronze(spark, enriched_df, target_path)
                    total_incoming += stats["incoming_deduped"]
                    total_inserted += stats["inserted"]
                    total_after = stats["total_after"]

                    if chunk_path != csv_path and chunk_path.exists():
                        chunk_path.unlink()

                summary[target_name] = {
                    "incoming_deduped": total_incoming,
                    "inserted": total_inserted,
                    "total_after": total_after,
                }
                log_event(
                    logger,
                    "Ingested Synthea table to Bronze",
                    table=target_name,
                    target_path=target_path,
                    batch_id=batch_id,
                    chunked=(rows_per_chunk > 0),
                    **summary[target_name],
                )

        log_event(logger, "Synthea Bronze ingestion complete", summary=summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
