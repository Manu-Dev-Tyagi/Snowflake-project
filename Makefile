PY ?= python
SQL = sql/00_setup.sql sql/01_bronze.sql sql/02_streams.sql sql/03_silver.sql sql/04_tasks.sql sql/05_gold.sql sql/06_quality.sql

.PHONY: install test data1 data2 deploy load1 load2 process kafka-up kafka-produce kafka-consume teardown

install:
	$(PY) -m pip install -r requirements.txt -r requirements-dev.txt

test:
	$(PY) -m pytest -q

data1:
	$(PY) -m data_generator.generate --batch 1 --out data/batch_1

data2:
	$(PY) -m data_generator.generate --batch 2 --out data/batch_2

deploy:
	$(PY) scripts/run_sql.py $(SQL)

load1:
	$(PY) scripts/load_batch.py --dir data/batch_1

load2:
	$(PY) scripts/load_batch.py --dir data/batch_2

# run the silver loads + quality checks immediately instead of waiting for the task schedule
process:
	$(PY) scripts/run_sql.py sql/utils/process_now.sql

kafka-up:
	docker compose -f kafka/docker-compose.yml up -d

kafka-produce:
	$(PY) kafka/producer.py --dir data/batch_2

kafka-consume:
	$(PY) kafka/consumer_to_files.py --out data/kafka_batches --idle-exit 15

teardown:
	$(PY) scripts/run_sql.py sql/99_teardown.sql
