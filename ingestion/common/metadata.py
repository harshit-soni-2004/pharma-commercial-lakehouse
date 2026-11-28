"""Bronze metadata, deterministic row hashing, and idempotent left-anti append helpers."""

from __future__ import annotations

import hashlib
import uuid
from typing import Iterable

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F


def compute_row_hash_python(row: dict[str, object], data_columns: Iterable[str]) -> str:
    """Deterministic SHA-256 hash over ordered data columns (excludes _ metadata)."""
    parts: list[str] = []
    for col_name in sorted(data_columns):
        if col_name.startswith("_"):
            continue
        val = row.get(col_name)
        parts.append("__NULL__" if val is None else str(val))
    canonical = "||".join(parts)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_row_hash_column(data_columns: Iterable[str]) -> Column:
    """Spark SQL expression for deterministic SHA-256 _row_hash excluding _ metadata."""
    clean_cols = sorted(c for c in data_columns if not c.startswith("_"))
    exprs = [F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in clean_cols]
    return F.sha2(F.concat_ws("||", *exprs), 256)


def add_bronze_metadata(
    df: DataFrame,
    source_file: str,
    data_columns: list[str],
    batch_id: str | None = None,
) -> DataFrame:
    """Attach _ingest_ts, _source_file, _batch_id, and _row_hash to a Bronze DataFrame."""
    resolved_batch_id = batch_id or str(uuid.uuid4())
    return (
        df.withColumn("_row_hash", compute_row_hash_column(data_columns))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_batch_id", F.lit(resolved_batch_id))
    )


def merge_into_bronze(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    dedupe_key: str = "_row_hash",
) -> dict[str, int]:
    """Deduplicate incoming batch on _row_hash, left-anti join against target keys, and append."""
    deduped_df = df.dropDuplicates([dedupe_key])

    if not DeltaTable.isDeltaTable(spark, target_path):
        deduped_df.write.format("delta").mode("overwrite").save(target_path)
        after_count = spark.read.format("delta").load(target_path).count()
        return {
            "incoming_deduped": after_count,
            "inserted": after_count,
            "total_after": after_count,
        }

    existing_keys = spark.read.format("delta").load(target_path).select(dedupe_key)
    before_count = existing_keys.count()
    new_rows_df = deduped_df.join(existing_keys, on=dedupe_key, how="left_anti")

    # Materialize count of genuinely new rows before appending to avoid double-scan
    new_rows_df.write.format("delta").mode("append").save(target_path)
    after_count = spark.read.format("delta").load(target_path).count()
    inserted = after_count - before_count
    return {
        "incoming_deduped": deduped_df.count(),
        "inserted": inserted,
        "total_after": after_count,
    }
