COMPOSE=docker compose

.PHONY: build up down logs bootstrap submit-pipeline submit-sql report clean

build:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f spark-master

bootstrap:
	$(COMPOSE) run --rm spark-master submit /opt/project/apps/bootstrap_data.py --dataset all

submit-pipeline:
	$(COMPOSE) run --rm spark-master submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--properties-file /opt/project/conf/spark-defaults.conf \
		/opt/project/apps/pipeline_batch.py

submit-sql:
	$(COMPOSE) run --rm spark-master submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--properties-file /opt/project/conf/spark-defaults.conf \
		/opt/project/apps/sql_analytics.py

report:
	$(COMPOSE) run --rm spark-master submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--properties-file /opt/project/conf/spark-defaults.conf \
		/opt/project/apps/report_metrics.py

clean:
	$(COMPOSE) down -v
