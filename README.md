# APACHE SPARK MAESTRIA PROJECT (DOCKER + BIG DATA PIPELINE)

Proyecto profesional de Apache Spark sobre Docker con arquitectura distribuida, ingesta de datos reales, pipeline por capas (bronze/silver/gold), analitica SQL y reporte final de calidad.

## Arquitectura

- Spark Master: `spark://spark-master:7077`
- 2 Spark Workers
- Spark History Server
- Jobs PySpark orquestados con `make`
- Data lake local en formato Parquet:
  - `data/lakehouse/bronze`
  - `data/lakehouse/silver`
  - `data/lakehouse/gold`

## Stack tecnico

- Apache Spark 3.5.6
- Python 3.11
- Docker / Docker Compose
- PySpark + Pandas + PyArrow + Requests + PyYAML

## Fuentes de datos (full datos)

Se usan datasets publicos descargados automaticamente:

- OWID COVID dataset (global, grande):
  - `https://raw.githubusercontent.com/owid/covid-19-data/master/public/data/owid-covid-data.csv`
- OpenFlights routes dataset:
  - `https://raw.githubusercontent.com/jpatokal/openflights/master/data/routes.dat`

Configuradas en `configs/data_sources.yml`.

Si no hay red, el bootstrap genera datos sinteticos de respaldo para garantizar que el proyecto siempre funcione.

## Estructura del repo

- `Dockerfile`: imagen Spark custom lista para cluster.
- `docker-compose.yml`: master + workers + history.
- `entrypoint.sh`: roles `master`, `worker`, `history`, `submit`.
- `conf/spark-defaults.conf`: tuning base de Spark.
- `apps/bootstrap_data.py`: descarga datasets y fallback offline.
- `apps/pipeline_batch.py`: ETL bronze/silver/gold.
- `apps/sql_analytics.py`: consultas SQL top resultados.
- `apps/report_metrics.py`: reporte final de volumen y KPIs.
- `Makefile`: comandos operativos.

## Ejecucion end-to-end

1. Construir imagen y levantar cluster:

```bash
make build
make up
```

2. Descargar datos:

```bash
make bootstrap
```

3. Ejecutar pipeline principal:

```bash
make submit-pipeline
```

4. Ejecutar analitica SQL:

```bash
make submit-sql
```

5. Generar reporte de metricas:

```bash
make report
```

## UIs y endpoints

- Spark Master UI: `http://localhost:8080`
- Worker UI #1: `http://localhost:8081`
- Worker UI #2: `http://localhost:8082`
- Spark History Server: `http://localhost:18080`

## Resultado del proyecto

Este proyecto implementa un flujo de ingenieria de datos de nivel profesional:

- Ingesta automatica de datos reales.
- Estandarizacion y limpieza de datos.
- Modelado analitico con capas lakehouse.
- KPI de paises y rutas.
- Reporte final listo para auditoria.

## Publicar en GitHub

Comandos para subir cambios:

```bash
git add .
git commit -m "spark maestria project: docker cluster + full data pipeline"
git push origin master
```

## Autor

Isaac Haro

## Licencia

MIT - Licencia del proyecto de Isaac Haro.
