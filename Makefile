.PHONY: setup start stop generate stream test clean

setup:  ## Install dependencies
	pip install -r requirements.txt

start:  ## Start Kafka + Zookeeper
	docker-compose up -d
	@echo "Kafka UI available at http://localhost:8080"

stop:  ## Stop infrastructure
	docker-compose down -v

generate:  ## Generate 60s of events to stdout
	python -m src.event_generator --rate 100 --duration 60

stream:  ## Start the Spark streaming pipeline
	spark-submit \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.1.0 \
		src/spark_streaming.py

test:  ## Run tests
	pytest tests/ -v

clean:  ## Remove generated data
	rm -rf data/
