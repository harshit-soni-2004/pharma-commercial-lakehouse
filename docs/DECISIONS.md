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

## 6. Phase 2 Memory Budget & Synthea Generation (`v3.3.0`)
- **Decision:** Replaced Bronze `DeltaTable.merge()` with `dropDuplicates("_row_hash")` -> `left_anti` join against target `_row_hash` -> `append`, plus 100k-row CSV chunking for `claims` and `encounters`.
  - Earlier monolithic `DeltaTable.merge()` (re-run) peaked `spark-worker` at **97.3%** and `spark-master` at **99.2%**.
  - Re-profiling a **cold load** of `synthea_claims` (751,764 rows) with chunking + `left_anti` append dropped `spark-worker` to **77.55%** (`1.163 GiB / 1.5 GiB`), while `spark-master` still hit **99.80%** (`1.247 GiB / 1.25 GiB`) and `minio` hit **87.69%** (`336.7 MiB / 384 MiB`).
  - Raised `spark-master` to `1664m` (re-measured peak **78.70%**) and `minio` to `512m` (re-measured peak **49.96%**); during CMS double-ingest (`~534k` sampled rows/year), `spark-worker` peaked at **90.95%** (`1.364 GiB / 1.5 GiB`), so `spark-worker` was raised to `1792m` (keeping all containers < 85% on the `8.7 GiB` Docker VM). `dagster-daemon` peaked at **81.38%** (next limit to raise if Dagster gets heavier in Phase 8). Confirmed `dagster-webserver` `mem_limit` is `512m`. Total always-on stack = **7.00 GiB (7,168 MiB)** (`postgres: 256m`, `minio: 512m`, `spark-master: 1664m`, `spark-worker: 1792m`, `spark-thrift: 768m`, `mlflow: 768m`, `dagster-webserver: 512m`, `dagster-daemon: 512m`, `streamlit: 384m`).
- **Synthea `tools` profile:** Run Synthea as a one-off `synthea` service (`profiles: ["tools"]`, `mem_limit: 2048m`, `-Xmx1536m`). Because always-on (6.25 GiB) + Synthea (2 GiB) exceeds Docker Desktop's 7.76 GiB VM, `make synthea` runs before `make up` or stops `mlflow`, `streamlit`, `dagster-webserver`, `dagster-daemon`, and `spark-thrift` first.
- **Pinned Artifact & Reference Date Policy:** `synthea-with-dependencies.jar` **v3.3.0** (`182,655,376` bytes, SHA-256: `8ba04f7d73abadd5a377e41edf24c5c83935a1cb07c6d982cd5db731ef1cf445`). Baseline 1,000-patient generation (`seed=42`) completed in `208.4s`; 5,000-patient generation completed in `837.69s`. Synthea's reference date is **not fixed** (wall-clock date at generation time is used), so `make synthea` is a **one-time generation step**—regenerating on a later calendar date produces new patient/encounter IDs and dates, which would append new rows on subsequent `make ingest`.

## 8. CMS Medicare Part D (`source: local` via DataLumos) & Manifest
- **Decision:** Use `source: local` mode in `config/pipeline.yaml` (`filename -> data_year` mapping under `data/cms_part_d/`), because `data.cms.gov` enforces Akamai bot/WAF protection (`HTTP 403 Access Denied`) against automated `requests`/`curl` clients. We intentionally do not use third-party HuggingFace mirrors to preserve official provenance.
- **Sampling & Hashing:** Stream line-by-line in O(1) memory, filter deterministically by `sha256(Prscrbr_NPI)` modulo 1000 (`sample_fraction: 0.02`) so the same prescribers are retained across both years, include `data_year` in `_row_hash`, and preserve original local CSVs (`delete_raw_after_sampling: false`).
- **Retrieval Manifest (Verified 2026-12-14):**
  - Source archive: DataLumos (`https://doi.org/10.3886/E247084V1`, mirroring CMS Medicare Part D Prescribers by Provider and Drug)
  - `MUP_DPR_RY24_P04_V10_DY22_NPIBN.csv` (`data_year=2022`): `3.482 GiB`, `25,869,521` raw rows, `515,739` sampled rows (`1.994%`), SHA-256 `a81ee7a58643bcd56a109ea5399f692a6352a64673f767a1d719c81aab86ae8f`
  - `MUP_DPR_RY25_P04_V10_DY23_NPIBN.csv` (`data_year=2023`): `3.611 GiB`, `26,794,878` raw rows, `534,079` sampled rows (`1.993%`), SHA-256 `63f8d21b891d8cc70c7c57a271855d32a2bfff6b176725ce8493ca8927b4c6c8`

## 9. openFDA FAERS Watermark Coverage Clamp
- **Decision:** Clamp `compute_date_windows()` to `min(max_receivedate, meta_last_updated)` using `sort=receivedate:desc&limit=1` rather than `meta.last_updated` alone.
- **Rationale:** Verified live that `meta.last_updated` (`2026-10-28`) can be weeks ahead of actual `max(receivedate)` (`20260930`). Clamping to real data coverage prevents `404` windows from advancing the watermark past unpublished FAERS dates.

## 10. Phase 3 Silver Cleansing, Drug Normalization & SCD Type 2
- **ZIP & State Rules:** `normalize_zip_py` returns `NULL` (counted in `null_zip_kept`) when invalid and never `'00000'`; 4-digit ZIPs missing a leading zero are restored **only** for known leading-zero states/territories (`CT, MA, ME, NH, NJ, PR, RI, VI, VT`). `normalize_state_py` validates against an explicit set of 50 US states + `DC, PR, VI, GU, AS, MP`.
- **Rejected vs. Kept-with-Null Accounting:** Null/empty business keys (`patient_id`, `provider_id`, `encounter_id`, `claim_id`, `safetyreportid`) or invalid 10-digit `npi` / negative CMS metrics are **rejected** to `s3a://silver/_rejected/<table>` with `_reject_reason`; invalid optional fields (`zip`, `state`, optional dates) are **kept with `NULL`** and counted. Every table enforces `input_rows == output_rows + rejected_rows + deduped_rows`.
- **Drug Normalization & Synonym Map:** `normalize_drug_ingredient_py` strips duration prefixes (`12/24/72 HR`), dosage/form tokens (`MG/ML`, `ACTUAT`, `SUBLINGUAL`, `ABUSE DETERRENT`, etc. without splitting `/` inside unit ratios), salts (`HYDROCHLORIDE`, `BITARTRATE`, etc.), sorts combination ingredients canonically on both sides, and applies deliberate synonym mappings (`ALENDRONIC ACID -> ALENDRONATE`, `VALPROIC ACID -> DIVALPROEX`)—each documented as an explicit assumption without forcing unknown matches.
- **Synthea Medications Dedup Key:** Uses `["patient_id", "encounter_id", "code", "start_ts", "stop_ts", "dispenses", "base_cost"]` rather than `["patient_id", "encounter_id", "code", "start_ts"]` because Synthea legitimately emits same-encounter initial dispenses alongside multi-dispense maintenance orders with different `STOP`/`DISPENSES`/`BASE_COST`.
- **FAERS Table Split:** Latest revision per `safetyreportid` (`safetyreportversion` desc, `receipt_date` desc, `_ingest_ts` desc) feeds `silver/faers_events`, `silver/faers_drugs`, and `silver/faers_reactions`.
- **SCD Type 2 (`dim_prescriber`, `dim_patient`, `dim_provider_clinical`):**
  - Initial Synthea snapshot uses fixed `effective_from = 1900-01-01`; CMS `dim_prescriber` collapses to 1 row per `(npi, data_year)` by highest claim volume (`Tot_Clms`), applied sequentially `2022-01-01` then `2023-01-01`.
  - **Approximations & Absent NPIs:** Yearly `YYYY-01-01` effective dates are approximations for annual CMS releases, and an NPI absent in 2023 keeps its 2022 version as `is_current = true` (absence in a Part D sample year does not imply retirement).
  - **Late-Arriving Data:** `reconcile_scd2_timeline` sorts all versions per business key chronologically, collapses consecutive identical `row_hash` rows, and recomputes `[effective_from, effective_to)` and `is_current` atomically via Delta `MERGE`, supporting late batches before, between, and after existing versions idempotently.
- **Silver Memory Limits:** Raised `minio` to `640m`, `spark-master` to `1792m`, and `spark-worker` to `2048m` (total always-on `7.50 GiB` on `8.7 GiB` Docker VM) after Silver peaked at `96.3%` / `96.0%` / `85.1%` under the tighter limits.

## 7. Source Linkage, Conformed Dimensions & Known Limitations
- **No Provider Join Across Sources:** Synthea `provider_id` values are synthetic UUIDs and do **not** join to CMS Medicare Part D `Prscrbr_NPI`. Therefore, Gold models keep two distinct provider dimensions: `dim_provider_clinical` (from Synthea) and `dim_prescriber` (from CMS NPI).
- **Conformed Dimensions Only:** Cross-source linkage is strictly via **Drug** (normalized generic name) and **Geography** (US state abbreviation).
- **Source-to-Target Mapping:**
  - **Synthea EHR:** `dim_patient`, `dim_payer`, `dim_provider_clinical`, `fact_claims`
  - **CMS Medicare Part D:** `dim_prescriber`, `fact_prescriptions`
  - **openFDA FAERS:** `fact_adverse_events`
- **Phase 4 Referential Integrity (RI) Scope:** RI checks validate within each source's boundary (`synthea_claims -> synthea_patients / synthea_providers / synthea_payers`; `cms_part_d -> valid NPI / drug`; `faers -> safetyreportid / drug`), rather than enforcing cross-source provider FKs.
- **Single-Writer Concurrency Assumption:** Bronze loads (`left_anti` + `append`) assume a single writer per table; Dagster schedules and sensors must not overlap concurrent runs targeting the same Bronze table.
- **Known Limitation (Drug Name Matching):** Synthea-to-CMS drug name matching is partial because Synthea uses RxNorm/clinical descriptions (with dosage/form) while CMS uses brand/generic strings. Silver will normalize generic names and explicitly log the match rate.




