.PHONY: up down ingest process visualize

up:
	docker-compose up -d

down:
	docker-compose down

ingest:
	docker exec spark-master python /opt/bitnami/spark/work-dir/src/ingestion/watcher.py

process:
	docker exec spark-master python /opt/bitnami/spark/work-dir/src/processing/spatial_join.py

visualize:
	@echo "Open src/analysis/hot_zone.ipynb to view the heatmap."
