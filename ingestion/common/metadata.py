"""Bronze metadata, deterministic row hashing, and idempotent Delta MERGE helpers."""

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
    """Deduplicate incoming batch on _row_hash and perform idempotent Delta MERGE (insert-only)."""
    deduped_df = df.dropDuplicates([dedupe_key])
    incoming_count = deduped_df.count()

    if not DeltaTable.isDeltaTable(spark, target_path):
        deduped_df.write.format("delta").mode("overwrite").save(target_path)
        after_count = spark.read.format("delta").load(target_path).count()
        return {
            "incoming_deduped": incoming_count,
            "inserted": after_count,
            "total_after": after_count,
        }

    target_dt = DeltaTable.forPath(spark, target_path)
    before_count = target_dt.toDF().count()
    (
        target_dt.alias("t")
        .merge(deduped_df.alias("s"), f"t.{dedupe_key} = s.{dedupe_key}")
        .whenNotMatchedInsertAll()
        .execute()
    )
    after_count = spark.read.format("delta").load(target_path).count()
    return {
        "incoming_deduped": incoming_count,
        "inserted": after_count - before_count,
        "total_after": after_count,
    }
