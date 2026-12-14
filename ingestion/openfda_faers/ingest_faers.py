"""Incremental openFDA FAERS ingestion with 1-day windows, search_after, backoff, and watermark."""

from __future__ import annotations

import argparse
import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import requests

from ingestion.common.config import load_pipeline_config
from ingestion.common.logging_utils import get_logger, log_event

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger("openfda.faers")

SOURCE_NAME = "openfda_faers"


def _get_faers_raw_schema():
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType(
        [
            StructField("safetyreportid", StringType(), nullable=False),
            StructField("receivedate", StringType(), nullable=False),
            StructField("raw_json", StringType(), nullable=False),
        ]
    )


def _get_watermark_schema():
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType(
        [
            StructField("source_name", StringType(), nullable=False),
            StructField("last_ingested_date", StringType(), nullable=False),
            StructField("last_batch_id", StringType(), nullable=False),
            StructField("records_ingested", StringType(), nullable=False),
            StructField("updated_at", StringType(), nullable=False),
        ]
    )


def require_api_key() -> str:
    """Require OPENFDA_API_KEY from environment; fail fast if unset."""
    key = os.environ.get("OPENFDA_API_KEY", "").strip()
    if not key:
        raise ValueError("OPENFDA_API_KEY environment variable is required and must not be empty.")
    return key


def redact_secrets(text: str, api_key: str) -> str:
    """Ensure API key never appears in logs or error messages."""
    redacted = re.sub(r"api_key=[^&\s]+", "api_key=***REDACTED***", text)
    if api_key:
        redacted = redacted.replace(api_key, "***REDACTED***")
    return redacted


def parse_next_link(link_header: str | None) -> str | None:
    """Extract rel='next' URL (used by openFDA search_after pagination) from Link header."""
    if not link_header:
        return None
    for part in link_header.split(","):
        if 'rel="next"' in part or "rel='next'" in part:
            match = re.search(r"<([^>]+)>", part)
            if match:
                return match.group(1)
    return None


def build_window_query(day_str: str, drugs: list[str]) -> str:
    """Build openFDA search query for a 1-day receivedate window and drug list."""
    drug_clause = "+OR+".join(f'patient.drug.medicinalproduct:"{d.upper()}"' for d in drugs)
    return f"receivedate:[{day_str}+TO+{day_str}]+AND+({drug_clause})"


def request_with_backoff(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None,
    api_key: str,
    retry_attempts: int = 5,
    backoff_seconds: float = 2.0,
    timeout_seconds: int = 30,
) -> requests.Response | None:
    """Execute HTTP GET with 404 empty handling and 429/5xx exponential backoff."""
    for attempt in range(retry_attempts):
        safe_url = redact_secrets(url, api_key)
        try:
            resp = session.get(url, params=params, timeout=timeout_seconds)
            log_event(
                logger,
                "openFDA API request",
                url=safe_url,
                status_code=resp.status_code,
                attempt=attempt + 1,
            )
            if resp.status_code == 200:
                return resp
            if resp.status_code == 404:
                return None
            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                retry_after = resp.headers.get("Retry-After")
                wait_s = (
                    float(retry_after)
                    if retry_after and retry_after.isdigit()
                    else backoff_seconds * (2**attempt)
                )
                log_event(
                    logger,
                    "openFDA rate-limited or server error; backing off",
                    status_code=resp.status_code,
                    wait_seconds=wait_s,
                    attempt=attempt + 1,
                )
                time.sleep(wait_s)
                continue
            raise RuntimeError(
                f"openFDA API error HTTP {resp.status_code} for {safe_url}: "
                f"{redact_secrets(resp.text[:300], api_key)}"
            )
        except requests.RequestException as exc:
            if attempt == retry_attempts - 1:
                raise RuntimeError(
                    f"openFDA request failed after {retry_attempts} attempts: "
                    f"{redact_secrets(str(exc), api_key)}"
                ) from exc
            wait_s = backoff_seconds * (2**attempt)
            log_event(
                logger,
                "openFDA request exception; backing off",
                error=redact_secrets(str(exc), api_key),
                wait_seconds=wait_s,
                attempt=attempt + 1,
            )
            time.sleep(wait_s)

    raise RuntimeError(f"openFDA API failed after {retry_attempts} retries for {redact_secrets(url, api_key)}")


def fetch_data_coverage_end(
    session: requests.Session,
    base_url: str,
    api_key: str,
    timeout_seconds: int = 30,
) -> tuple[str | None, str | None]:
    """Fetch (max_receivedate, meta_last_updated) as YYYYMMDD so watermark never advances past real coverage."""
    url = f"{base_url}?api_key={api_key}&sort=receivedate:desc&limit=1"
    resp = request_with_backoff(
        session=session,
        url=url,
        params=None,
        api_key=api_key,
        retry_attempts=3,
        backoff_seconds=1.0,
        timeout_seconds=timeout_seconds,
    )
    if resp is None:
        return None, None
    payload = resp.json()
    meta_date = payload.get("meta", {}).get("last_updated", "").replace("-", "").strip() or None
    results = payload.get("results", [])
    max_recv = str(results[0].get("receivedate", "")).strip() if results else None
    return (max_recv or None), meta_date


def fetch_day_window(
    session: requests.Session,
    base_url: str,
    day_str: str,
    drugs: list[str],
    api_key: str,
    page_limit: int = 999,
    min_interval_sec: float = 0.35,
    retry_attempts: int = 5,
    backoff_seconds: float = 2.0,
    timeout_seconds: int = 30,
) -> tuple[list[dict[str, str]], int]:
    """Fetch all FAERS events for a 1-day window using Link/search_after pagination.

    Returns (records, api_meta_total).
    """
    records: list[dict[str, str]] = []
    api_total = 0
    search_q = build_window_query(day_str, drugs)
    next_url: str | None = f"{base_url}?api_key={api_key}&search={search_q}&limit={page_limit}"

    while next_url:
        time.sleep(min_interval_sec)
        resp = request_with_backoff(
            session=session,
            url=next_url,
            params=None,
            api_key=api_key,
            retry_attempts=retry_attempts,
            backoff_seconds=backoff_seconds,
            timeout_seconds=timeout_seconds,
        )
        if resp is None:
            break
        payload = resp.json()
        if api_total == 0:
            api_total = int(payload.get("meta", {}).get("results", {}).get("total", 0))
        for item in payload.get("results", []):
            report_id = str(item.get("safetyreportid", "")).strip()
            recv_date = str(item.get("receivedate", day_str)).strip()
            if report_id:
                records.append(
                    {
                        "safetyreportid": report_id,
                        "receivedate": recv_date,
                        "raw_json": json.dumps(item, sort_keys=True),
                    }
                )
        next_url = parse_next_link(resp.headers.get("Link"))

    return records, api_total


def compute_date_windows(
    last_ingested_date: str | None,
    start_date: str,
    end_date: str,
    lookback_days: int,
    meta_last_updated: str | None = None,
) -> list[str]:
    """Compute list of YYYYMMDD 1-day windows with lookback overlap, clamped to meta.last_updated."""
    start_dt = datetime.strptime(start_date, "%Y%m%d").date()
    end_dt = datetime.strptime(end_date, "%Y%m%d").date()
    if meta_last_updated:
        pub_dt = datetime.strptime(meta_last_updated, "%Y%m%d").date()
        end_dt = min(end_dt, pub_dt)

    if last_ingested_date:
        wm_dt = datetime.strptime(last_ingested_date, "%Y%m%d").date()
        effective_start = max(start_dt, wm_dt - timedelta(days=lookback_days))
    else:
        effective_start = start_dt

    days: list[str] = []
    cur = effective_start
    while cur <= end_dt:
        days.append(cur.strftime("%Y%m%d"))
        cur += timedelta(days=1)
    return days


def read_watermark(spark: SparkSession, watermark_path: str, source_name: str = SOURCE_NAME) -> str | None:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not DeltaTable.isDeltaTable(spark, watermark_path):
        return None
    df = spark.read.format("delta").load(watermark_path).filter(F.col("source_name") == source_name)
    rows = df.select("last_ingested_date").collect()
    return rows[0]["last_ingested_date"] if rows else None


def update_watermark(
    spark: SparkSession,
    watermark_path: str,
    last_date: str,
    batch_id: str,
    records_ingested: int,
    source_name: str = SOURCE_NAME,
) -> None:
    from delta.tables import DeltaTable

    row = [
        (
            source_name,
            last_date,
            batch_id,
            str(records_ingested),
            datetime.utcnow().isoformat(),
        )
    ]
    wm_df = spark.createDataFrame(row, schema=_get_watermark_schema())
    if not DeltaTable.isDeltaTable(spark, watermark_path):
        wm_df.write.format("delta").mode("overwrite").save(watermark_path)
        return
    dt = DeltaTable.forPath(spark, watermark_path)
    (
        dt.alias("t")
        .merge(wm_df.alias("s"), "t.source_name = s.source_name")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main() -> None:
    from ingestion.common.metadata import add_bronze_metadata, merge_into_bronze
    from ingestion.common.spark_session import get_spark_session

    parser = argparse.ArgumentParser(description="Incremental openFDA FAERS ingestion")
    parser.add_argument(
        "--fail-after-windows",
        type=int,
        default=int(os.environ.get("FAERS_FAIL_AFTER_WINDOWS", "0")),
        help="Simulate a mid-batch failure after N windows (0 = disabled)",
    )
    args = parser.parse_args()

    api_key = require_api_key()
    cfg = load_pipeline_config()
    bronze_bucket = cfg["storage"]["bronze_bucket"].rstrip("/")
    faers_cfg = cfg["ingestion"]["openfda"]

    target_path = f"{bronze_bucket}/openfda_faers_events"
    watermark_path = f"{bronze_bucket}/_ingestion_watermark"

    spark_cfg = cfg.get("spark", {})
    spark = get_spark_session(
        app_name="bronze-openfda-faers-ingest",
        shuffle_partitions=int(spark_cfg.get("shuffle_partitions", 4)),
        max_partition_bytes=str(spark_cfg.get("max_partition_bytes", "32m")),
    )

    batch_id = str(uuid.uuid4())
    session = requests.Session()
    total_inserted = 0

    try:
        max_receivedate, meta_last_updated = fetch_data_coverage_end(
            session=session,
            base_url=faers_cfg["base_url"],
            api_key=api_key,
            timeout_seconds=int(faers_cfg.get("timeout_seconds", 30)),
        )
        coverage_cap = (
            min(max_receivedate, meta_last_updated)
            if (max_receivedate and meta_last_updated)
            else (max_receivedate or meta_last_updated)
        )
        last_wm = read_watermark(spark, watermark_path)
        windows = compute_date_windows(
            last_ingested_date=last_wm,
            start_date=str(faers_cfg["start_date"]),
            end_date=str(faers_cfg["end_date"]),
            lookback_days=int(faers_cfg.get("lookback_days", 7)),
            meta_last_updated=coverage_cap,
        )
        log_event(
            logger,
            "Starting openFDA FAERS ingestion",
            max_receivedate=max_receivedate,
            meta_last_updated=meta_last_updated,
            coverage_cap=coverage_cap,
            last_watermark=last_wm,
            window_count=len(windows),
            windows=windows,
        )

        for idx, day_str in enumerate(windows, start=1):
            if args.fail_after_windows > 0 and idx > args.fail_after_windows:
                raise RuntimeError(f"Simulated mid-batch failure before window {day_str}")

            records, api_total = fetch_day_window(
                session=session,
                base_url=faers_cfg["base_url"],
                day_str=day_str,
                drugs=faers_cfg["drugs"],
                api_key=api_key,
                page_limit=int(faers_cfg.get("page_limit", 999)),
                min_interval_sec=float(faers_cfg.get("min_request_interval_sec", 0.35)),
                retry_attempts=int(faers_cfg.get("retry_attempts", 5)),
                backoff_seconds=float(faers_cfg.get("backoff_seconds", 2.0)),
                timeout_seconds=int(faers_cfg.get("timeout_seconds", 30)),
            )

            inserted = 0
            if records:
                raw_df = spark.createDataFrame(records, schema=_get_faers_raw_schema())
                enriched_df = add_bronze_metadata(
                    raw_df,
                    source_file=f"openfda_faers_{day_str}.json",
                    data_columns=["safetyreportid", "receivedate", "raw_json"],
                    batch_id=batch_id,
                )
                stats = merge_into_bronze(spark, enriched_df, target_path)
                inserted = stats["inserted"]
                total_inserted += inserted

            # Only advance watermark AFTER Delta write succeeds
            update_watermark(spark, watermark_path, day_str, batch_id, len(records))
            log_event(
                logger,
                "Completed FAERS window and updated watermark",
                window=day_str,
                api_meta_total=api_total,
                fetched=len(records),
                inserted=inserted,
            )

        log_event(logger, "FAERS ingestion complete", total_inserted=total_inserted)
    finally:
        session.close()
        spark.stop()


if __name__ == "__main__":
    main()
