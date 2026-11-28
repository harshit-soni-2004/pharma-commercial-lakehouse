"""Stream, deterministically sample by NPI, and ingest CMS Medicare Part D CSVs to Bronze."""

from __future__ import annotations

import csv
import hashlib
import uuid
from pathlib import Path

import requests

from ingestion.common.config import (
    build_string_struct_type,
    load_pipeline_config,
    load_schemas_config,
)
from ingestion.common.logging_utils import get_logger, log_event
from ingestion.common.metadata import add_bronze_metadata, merge_into_bronze
from ingestion.common.spark_session import get_spark_session

logger = get_logger("cms_part_d.ingest")


def is_npi_sampled(npi: str, sample_fraction: float) -> bool:
    """Deterministic SHA-256 modulo sampling by Prscrbr_NPI (identical across data years)."""
    if not npi:
        return False
    digest = hashlib.sha256(npi.strip().encode("utf-8")).hexdigest()
    bucket = int(digest[:8], 16) % 1000
    threshold = int(round(sample_fraction * 1000))
    return bucket < threshold


def stream_and_sample_csv(
    url_or_path: str,
    data_year: str,
    sampled_csv_path: Path,
    expected_columns: list[str],
    sample_fraction: float,
    cache_raw_path: Path | None = None,
    delete_raw_after_sampling: bool = True,
) -> dict[str, int]:
    """Stream CMS Part D CSV from URL or local file, sample by NPI in O(1) memory."""
    raw_cols = [c for c in expected_columns if c != "data_year"]
    sampled_csv_path.parent.mkdir(parents=True, exist_ok=True)

    total_rows = 0
    kept_rows = 0

    def _process_lines(line_iter) -> None:
        nonlocal total_rows, kept_rows
        reader = csv.reader(line_iter)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"Empty CMS Part D CSV source: {url_or_path}") from exc

        if header != raw_cols:
            raise ValueError(
                f"CMS Part D header mismatch ({data_year}): expected={raw_cols}, actual={header}"
            )

        npi_idx = header.index("Prscrbr_NPI")
        with sampled_csv_path.open("w", encoding="utf-8", newline="") as out_fh:
            writer = csv.writer(out_fh)
            writer.writerow(expected_columns)
            for row in reader:
                total_rows += 1
                if len(row) != len(raw_cols):
                    continue
                if is_npi_sampled(row[npi_idx], sample_fraction):
                    writer.writerow([*row, str(data_year)])
                    kept_rows += 1

    local_candidate = Path(url_or_path)
    if local_candidate.exists():
        log_event(logger, "Reading local CMS Part D CSV", path=str(local_candidate), year=data_year)
        with local_candidate.open("r", encoding="utf-8", errors="replace", newline="") as fh:
            _process_lines(fh)
    elif cache_raw_path and cache_raw_path.exists():
        log_event(logger, "Reading cached CMS Part D CSV", path=str(cache_raw_path), year=data_year)
        with cache_raw_path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
            _process_lines(fh)
    else:
        log_event(logger, "Streaming CMS Part D CSV", url=url_or_path, year=data_year)
        with requests.get(
            url_or_path,
            stream=True,
            timeout=60,
            headers={"User-Agent": "Mozilla/5.0"},
        ) as resp:
            if resp.status_code != 200:
                raise RuntimeError(
                    f"Failed to download CMS Part D ({data_year}) from {url_or_path}: HTTP {resp.status_code}"
                )
            lines = (
                line.decode("utf-8", errors="replace")
                for line in resp.iter_lines(decode_unicode=False)
                if line
            )
            _process_lines(lines)

    if delete_raw_after_sampling and cache_raw_path and cache_raw_path.exists():
        cache_raw_path.unlink()
        log_event(logger, "Deleted raw cached CMS file after sampling", path=str(cache_raw_path))

    return {"total_rows_scanned": total_rows, "sampled_rows_kept": kept_rows}


def main() -> None:
    pipeline_cfg = load_pipeline_config()
    schemas_cfg = load_schemas_config()["bronze_tables"]["cms_part_d_prescribers"]
    expected_cols: list[str] = schemas_cfg["columns"]

    bronze_bucket = pipeline_cfg["storage"]["bronze_bucket"].rstrip("/")
    cms_cfg = pipeline_cfg["ingestion"]["cms_part_d"]
    source_mode = cms_cfg.get("source", "local")
    sample_fraction = float(cms_cfg.get("sample_fraction", 0.02))
    cache_dir = Path(cms_cfg.get("cache_dir", "/app/data/cms_part_d"))
    delete_raw = bool(cms_cfg.get("delete_raw_after_sampling", True))
    datasets: list[dict[str, str]] = cms_cfg.get("files") or cms_cfg.get("datasets") or []

    if not datasets:
        raise ValueError(
            "No CMS Part D files configured in config/pipeline.yaml (ingestion.cms_part_d.files)."
        )

    spark_cfg = pipeline_cfg.get("spark", {})
    spark = get_spark_session(
        app_name="bronze-cms-part-d-ingest",
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        max_partition_bytes=str(spark_cfg.get("max_partition_bytes", "32m")),
    )

    batch_id = str(uuid.uuid4())
    explicit_schema = build_string_struct_type(expected_cols)
    target_path = f"{bronze_bucket}/cms_part_d_prescribers"

    try:
        for ds in datasets:
            year = str(ds["data_year"])
            if source_mode == "local":
                filename = ds.get("filename") or ds.get("local_path")
                if not filename:
                    raise ValueError(f"Missing 'filename' for CMS Part D year {year}")
                raw_path = Path(filename) if Path(filename).is_absolute() else cache_dir / filename
                source = str(raw_path)
                raw_cache = raw_path
            else:
                source = ds.get("local_path") or ds["url"]
                raw_cache = cache_dir / f"raw_{year}.csv"
            sampled_path = cache_dir / f"sampled_{year}.csv"

            sample_stats = stream_and_sample_csv(
                url_or_path=source,
                data_year=year,
                sampled_csv_path=sampled_path,
                expected_columns=expected_cols,
                sample_fraction=sample_fraction,
                cache_raw_path=raw_cache,
                delete_raw_after_sampling=delete_raw,
            )
            log_event(logger, "Sampled CMS Part D year", data_year=year, **sample_stats)

            raw_df = (
                spark.read.option("header", "true")
                .option("inferSchema", "false")
                .option("mode", "FAILFAST")
                .schema(explicit_schema)
                .csv(str(sampled_path))
            )
            enriched_df = add_bronze_metadata(
                raw_df,
                source_file=f"cms_part_d_{year}.csv",
                data_columns=expected_cols,
                batch_id=batch_id,
            )
            merge_stats = merge_into_bronze(spark, enriched_df, target_path)
            log_event(
                logger,
                "Ingested CMS Part D year to Bronze",
                data_year=year,
                target_path=target_path,
                batch_id=batch_id,
                **merge_stats,
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
