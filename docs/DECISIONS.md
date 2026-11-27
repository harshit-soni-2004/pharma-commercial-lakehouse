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

## 4. Spark Standalone Resource Allocation & Container Memory Budget (`docker-compose.yml` & `spark-defaults.conf`)
- **Decision:** Enforce explicit per-service `mem_limit` values in `docker-compose.yml` totaling **5.88 GiB (6,016 MiB)** across all 9 long-running services, alongside bounded Spark memory/core settings:
  - `postgres`: `256m`
  - `minio`: `384m` (`minio-init` transient: `256m`)
  - `spark-master`: `896m` (`SPARK_DAEMON_MEMORY=256m`, leaving headroom for client-mode `spark-submit` driver at `512m`)
  - `spark-worker`: `1536m` (`--memory 1280M --cores 2`)
  - `spark-thrift`: `768m` (`--driver-memory 512m`, `spark.cores.max=1`, `spark.executor.memory=512m`)
  - `mlflow`: `768m` (raised from `384m` after `docker stats` showed 96% utilization)
  - `dagster-webserver`: `512m`
  - `dagster-daemon`: `512m` (`start_period: 60s` for cold-start Postgres/gRPC heartbeat)
  - `streamlit`: `384m`
  - `infra/spark/spark-defaults.conf`: `spark.cores.max=1`, `spark.executor.memory=512m`, `spark.driver.memory=512m` (Spark 3.5 requires >=450 MiB minimum heap per `UnifiedMemoryManager`)
- **Rationale:** Keeps the entire 9-service stack comfortably under ~5.88 GiB on a ~7.5 GiB Docker Desktop VM without OOM/API 500 errors. Capping `HiveThriftServer2` at 1 core and `512m` executor memory prevents it from starving concurrent batch `spark-submit` jobs on the 2-core worker.

## 5. `spark-thrift` Healthcheck `start_period: 120s`
- **Decision:** Set `spark-thrift` healthcheck `start_period: 120s`, `interval: 10s`, `retries: 15`.
- **Rationale:** Observed on cold start that initializing the embedded Derby Hive Metastore takes ~140s before `HiveThriftServer2` binds port `10000`. A `20s` `start_period` caused premature unhealthy status 1 second before startup completed.



