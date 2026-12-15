"""Timeline-safe SCD Type 2 Delta MERGE engine supporting late-arriving data and idempotency."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def compute_tracked_hash(df: DataFrame, tracked_cols: list[str]) -> DataFrame:
    exprs = [F.coalesce(F.col(c).cast("string"), F.lit("__NULL__")) for c in sorted(tracked_cols)]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *exprs), 256))


def reconcile_scd2_timeline(
    combined_df: DataFrame,
    business_key: str,
    tracked_cols: list[str],
) -> DataFrame:
    """Reconcile SCD2 timeline per business_key: collapse consecutive identical hashes, no overlaps."""
    w_dedupe_ts = Window.partitionBy(business_key, "effective_from").orderBy(
        F.col("_batch_ts").desc_nulls_last(), F.col("row_hash").asc()
    )
    per_date = (
        combined_df.withColumn("_ts_rn", F.row_number().over(w_dedupe_ts))
        .filter(F.col("_ts_rn") == 1)
        .drop("_ts_rn")
    )

    w_asc = Window.partitionBy(business_key).orderBy(F.col("effective_from").asc())
    with_prev = per_date.withColumn("_prev_hash", F.lag("row_hash").over(w_asc))
    # Keep first version or any version whose tracked attributes actually changed vs prior version
    changed_only = with_prev.filter(
        F.col("_prev_hash").isNull() | (F.col("row_hash") != F.col("_prev_hash"))
    ).drop("_prev_hash")

    w_final = Window.partitionBy(business_key).orderBy(F.col("effective_from").asc())
    reconciled = (
        changed_only.withColumn(
            "effective_to",
            F.coalesce(F.lead("effective_from").over(w_final), F.lit("9999-12-31").cast("date")),
        )
        .withColumn("is_current", F.lead("effective_from").over(w_final).isNull())
        .withColumn(
            "surrogate_key",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col(business_key).cast("string"),
                    F.col("effective_from").cast("string"),
                ),
                256,
            ),
        )
    )
    ordered_cols = [
        "surrogate_key",
        business_key,
        *tracked_cols,
        "effective_from",
        "effective_to",
        "is_current",
        "row_hash",
    ]
    return reconciled.select(*ordered_cols)


def apply_scd2_merge(
    spark: SparkSession,
    incoming_df: DataFrame,
    target_path: str,
    business_key: str,
    tracked_cols: list[str],
    effective_from_col: str = "effective_from",
) -> dict[str, int]:
    """Apply idempotent, late-arrival-safe SCD2 Delta MERGE on target_path."""
    staged = (
        incoming_df.withColumn("effective_from", F.col(effective_from_col).cast("date"))
        .withColumn("_batch_ts", F.current_timestamp())
    )
    staged = compute_tracked_hash(staged, tracked_cols)

    if not DeltaTable.isDeltaTable(spark, target_path):
        initial = reconcile_scd2_timeline(staged, business_key, tracked_cols)
        initial.write.format("delta").mode("overwrite").save(target_path)
        total = spark.read.format("delta").load(target_path).count()
        return {"total_after": total, "inserted_or_updated": total}

    target_dt = DeltaTable.forPath(spark, target_path)
    existing_df = target_dt.toDF().select(
        business_key, *tracked_cols, "effective_from", "row_hash"
    ).withColumn("_batch_ts", F.lit(None).cast("timestamp"))

    staged_slim = staged.select(business_key, *tracked_cols, "effective_from", "row_hash", "_batch_ts")
    affected_keys = staged_slim.select(business_key).distinct()

    # Only reconcile timelines for keys present in the incoming batch
    existing_affected = existing_df.join(affected_keys, on=business_key, how="inner")
    reconciled_affected = reconcile_scd2_timeline(
        existing_affected.unionByName(staged_slim),
        business_key=business_key,
        tracked_cols=tracked_cols,
    )

    # Atomic Delta MERGE across full table (preserves unaffected keys, e.g. 2022 NPIs absent in 2023)
    existing_full = target_dt.toDF()
    existing_affected_full = existing_full.join(affected_keys, on=business_key, how="inner")

    diff_new = reconciled_affected.select("surrogate_key", "effective_to", "is_current", "row_hash").subtract(
        existing_affected_full.select("surrogate_key", "effective_to", "is_current", "row_hash")
    )
    diff_old = existing_affected_full.select("surrogate_key", "effective_to", "is_current", "row_hash").subtract(
        reconciled_affected.select("surrogate_key", "effective_to", "is_current", "row_hash")
    )
    changed_count = diff_new.count() + diff_old.count()
    if changed_count == 0:
        total = existing_full.count()
        return {"total_after": total, "inserted_or_updated": 0}

    existing_unaffected = existing_full.join(affected_keys, on=business_key, how="left_anti").select(
        *reconciled_affected.columns
    )
    full_reconciled = existing_unaffected.unionByName(reconciled_affected)

    (
        target_dt.alias("t")
        .merge(full_reconciled.alias("s"), "t.surrogate_key = s.surrogate_key")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
    total = spark.read.format("delta").load(target_path).count()
    return {"total_after": total, "inserted_or_updated": changed_count}
