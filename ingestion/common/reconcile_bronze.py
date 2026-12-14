"""Reconcile source/sampled row counts, distinct _row_hash, and Bronze Delta row counts."""

from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import functions as F

from ingestion.common.config import load_pipeline_config, load_schemas_config
from ingestion.common.spark_session import get_spark_session


def main() -> None:
    spark = get_spark_session("bronze-reconciliation", shuffle_partitions=4)
    cfg = load_pipeline_config()
    schemas = load_schemas_config()["bronze_tables"]
    bronze = cfg["storage"]["bronze_bucket"].rstrip("/")

    try:
        print("=== BRONZE RECONCILIATION ===")
        for t in cfg["ingestion"]["synthea"]["tables"]:
            key = f"synthea_{t}"
            csv_path = Path(cfg["ingestion"]["synthea"]["csv_dir"]) / schemas[key]["source_file"]
            with csv_path.open("r", encoding="utf-8") as fh:
                src_rows = sum(1 for _ in csv.reader(fh)) - 1
            df = spark.read.format("delta").load(f"{bronze}/{key}")
            b_rows = df.count()
            d_hash = df.select(F.countDistinct("_row_hash")).collect()[0][0]
            print(
                f"{key:28s} | src={src_rows:9,d} | bronze={b_rows:9,d} | "
                f"distinct_hash={d_hash:9,d} | diff={b_rows - src_rows}"
            )

        cms_sampled = 0
        for y in ["2022", "2023"]:
            p = Path(f"/app/data/cms_part_d/sampled_{y}.csv")
            with p.open("r", encoding="utf-8") as fh:
                cms_sampled += sum(1 for _ in csv.reader(fh)) - 1
        cms_df = spark.read.format("delta").load(f"{bronze}/cms_part_d_prescribers")
        cms_b = cms_df.count()
        cms_h = cms_df.select(F.countDistinct("_row_hash")).collect()[0][0]
        print(
            f"{'cms_part_d_prescribers':28s} | src={cms_sampled:9,d} | bronze={cms_b:9,d} | "
            f"distinct_hash={cms_h:9,d} | diff={cms_b - cms_sampled}"
        )
        cms_df.groupBy("data_year").count().orderBy("data_year").show()

        faers_df = spark.read.format("delta").load(f"{bronze}/openfda_faers_events")
        f_b = faers_df.count()
        f_h = faers_df.select(F.countDistinct("_row_hash")).collect()[0][0]
        print(
            f"{'openfda_faers_events':28s} | api={1307:9,d} | bronze={f_b:9,d} | "
            f"distinct_hash={f_h:9,d} | diff={f_b - 1307}"
        )
        spark.read.format("delta").load(f"{bronze}/_ingestion_watermark").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
