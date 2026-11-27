.PHONY: up down logs ps smoke-test synthea ingest-synthea ingest-cms ingest silver gold test train dashboard lint

COMPOSE := docker compose
APP_EXEC := $(COMPOSE) exec -T dagster-webserver
SPARK_EXEC := $(COMPOSE) exec -T spark-master

up:
	$(COMPOSE) up -d --build --wait
	@echo "All services are up and healthy!"

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

smoke-test:
	$(SPARK_EXEC) /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		/app/infra/scripts/smoke_test_delta.py

synthea:
	$(COMPOSE) stop mlflow streamlit dagster-webserver dagster-daemon spark-thrift || true
	$(COMPOSE) --profile tools run --rm synthea
	$(COMPOSE) up -d --wait

ingest-synthea:
	$(SPARK_EXEC) /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/ingestion/synthea/ingest_synthea.py

ingest-cms:
	$(SPARK_EXEC) /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/ingestion/cms_part_d/ingest_cms_part_d.py

ingest: ingest-synthea ingest-cms
	$(SPARK_EXEC) /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/ingestion/openfda_faers/ingest_faers.py

silver:
	$(SPARK_EXEC) /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/transform/run_silver.py

gold:
	$(APP_EXEC) dbt build --project-dir /app/dbt_project --profiles-dir /app/dbt_project

test:
	$(APP_EXEC) pytest /app/tests/unit
	$(SPARK_EXEC) pytest -m integration /app/tests/integration

train:
	$(APP_EXEC) python /app/ml/feature_engineering.py
	$(APP_EXEC) python /app/ml/train_readmission.py
	$(APP_EXEC) python /app/ml/batch_predict.py

dashboard:
	@echo "Streamlit dashboard is running at http://localhost:8501"
	@echo "Dagster UI is running at http://localhost:3000"
	@echo "MLflow UI is running at http://localhost:5000"
	@echo "MinIO Console is running at http://localhost:9001"

lint:
	$(APP_EXEC) ruff check /app
	$(APP_EXEC) black --check /app
