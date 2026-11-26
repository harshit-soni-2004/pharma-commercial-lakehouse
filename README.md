# Healthcare / Pharma Commercial Lakehouse

End-to-end, production-style Data Engineering & Data Science platform running locally via Docker Compose.

## Architecture (WIP)

- **Storage:** MinIO (S3-compatible) with `bronze`, `silver`, `gold`, `quarantine`, `mlflow` buckets
- **Compute:** PySpark 3.5 + Delta Lake 3.2
- **Orchestration:** Dagster
- **Modeling:** dbt
- **Data Quality:** Config-driven PySpark DQ + Quarantine DLQ
- **ML & Tracking:** scikit-learn, XGBoost, SHAP, MLflow
- **Dashboard:** Streamlit

## Quickstart

```bash
cp .env.example .env
make up
make smoke-test
```

Service URLs:
- **MinIO Console:** http://localhost:9001 (`minioadmin` / `minioadmin`)
- **Spark Master UI:** http://localhost:8080
- **Dagster UI:** http://localhost:3000
- **MLflow UI:** http://localhost:5000
- **Streamlit Dashboard:** http://localhost:8501
