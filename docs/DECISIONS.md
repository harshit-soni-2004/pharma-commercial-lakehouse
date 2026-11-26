# Architecture & Design Decisions

This document logs all key technical decisions, tradeoffs, and any deviations from the initial specification.

## 1. Unified Python 3.11 Across Spark & App Containers
- **Decision:** Build the Spark image (`infra/spark/Dockerfile`) on `python:3.11-slim-bookworm` with OpenJDK 17 and Apache Spark 3.5.3, rather than using the stock `apache/spark` image (which ships with older Python versions).
- **Rationale:** Guarantees Python 3.11 parity between the Spark driver, Spark executors, Dagster, dbt, and MLflow, preventing `PYTHON_VERSION` mismatch errors in PySpark UDFs and Pandas UDFs.

## 2. Pre-Bundled Delta Lake & S3A JARs
- **Decision:** Bake `delta-spark_2.12-3.2.1.jar`, `delta-storage-3.2.1.jar`, `hadoop-aws-3.3.4.jar`, and `aws-java-sdk-bundle-1.12.262.jar` directly into `$SPARK_HOME/jars/`.
- **Rationale:** Eliminates flaky runtime Ivy/Maven downloads on `spark-submit` and ensures offline/CI reproducibility.

## 3. MinIO S3-Compatible Storage (`cgr.dev/chainguard/minio`)
- **Decision:** Use MinIO with 5 dedicated buckets (`bronze`, `silver`, `gold`, `quarantine`, `mlflow`), pulled from `cgr.dev/chainguard/minio:latest`.
- **Rationale:** Mirrors AWS S3 semantics locally using standard `s3a://` paths so code can migrate to AWS S3 / Databricks / EMR with configuration-only changes. `minio/minio` was removed from public Docker Hub, so we use Chainguard's minimal public image as a drop-in replacement.

