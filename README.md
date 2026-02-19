# SPARK BIG DATA PIPELINE LAB

---

## Descripcion

**SPARK BIG DATA PIPELINE LAB** es un ecosistema completo de procesamiento distribuido con Apache Spark sobre Docker Compose. Implementa un pipeline ETL end-to-end con datos reales de alto volumen, transformaciones por capas tipo lakehouse (bronze/silver/gold), analitica SQL y reporte final de metricas.

El proyecto esta diseñado para ser:

- **Professional**: arquitectura y flujo alineados a practica real
- **Modular**: cada componente tiene un rol claro
- **Escalable**: cluster con multiples workers
- **Listo para produccion**: configuracion reproducible y auditable

---

## Arquitectura del Sistema

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        SPARK BIG DATA PIPELINE LAB                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   ┌─────────────┐     ┌─────────────┐     ┌─────────────┐                  │
│   │   OWID API  │────▶│   Bootstrap │────▶│   Raw Zone  │                  │
│   │ OpenFlights │     │   (Python)  │     │ data/raw/*  │                  │
│   └─────────────┘     └──────┬──────┘     └──────┬──────┘                  │
│                              │                    │                         │
│                              ▼                    ▼                         │
│                     ┌─────────────────────────────────────┐                 │
│                     │       Spark Cluster (Docker)       │                 │
│                     │  Master + Worker1 + Worker2        │                 │
│                     └───────────────┬─────────────────────┘                 │
│                                     │                                       │
│                                     ▼                                       │
│                     ┌─────────────────────────────────────┐                 │
│                     │ Lakehouse Parquet (bronze/silver/  │                 │
│                     │ gold) + SQL outputs + metrics      │                 │
│                     └───────────────┬─────────────────────┘                 │
│                                     │                                       │
│                                     ▼                                       │
│                     ┌─────────────────────────────────────┐                 │
│                     │ Spark History Server + Spark UI     │                 │
│                     └─────────────────────────────────────┘                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Flujo de Datos

1. **Extract**: `bootstrap_data.py` descarga datasets publicos (OWID + OpenFlights).
2. **Store Raw**: datos crudos en `data/raw/`.
3. **Transform**: `pipeline_batch.py` limpia y normaliza a `silver`.
4. **Load Analytical**: agregaciones y KPIs en `gold`.
5. **Visualize/Inspect**: Spark UI + History + consultas SQL + reporte de metricas.

---

## Stack Tecnologico

| Componente | Version | Descripcion |
|------------|---------|-------------|
| Apache Spark | 3.5.6 | Motor distribuido de procesamiento |
| Python | 3.11 | Lenguaje para jobs y bootstrap |
| Docker Compose | 2.x | Orquestacion de servicios |
| Java | OpenJDK 17 | Runtime de Spark |
| Pandas / PyArrow | 2.2.3 / 19.0.1 | Soporte de datos |

---

## Estructura del Proyecto

```
APACHE-SPARK/
│
├── docker-compose.yml
├── Dockerfile
├── .env.spark
├── Makefile
├── README.md
│
├── apps/
│   ├── bootstrap_data.py
│   ├── pipeline_batch.py
│   ├── sql_analytics.py
│   └── report_metrics.py
│
├── conf/
│   └── spark-defaults.conf
│
├── configs/
│   └── data_sources.yml
│
└── data/
    ├── raw/
    ├── lakehouse/
    └── outputs/
```

---

## Requisitos Previos

- Docker Engine 20.10+
- Docker Compose 2.0+
- 8GB RAM disponibles
- 20GB de espacio en disco recomendado

---

## Instalacion y Configuracion

### 1. Clonar el repositorio

```bash
git clone https://github.com/ieharo1/APACHE-SPARK.git
cd APACHE-SPARK
```

### 2. Revisar variables de entorno

Archivo `.env.spark`:

```bash
SPARK_MASTER_HOST=spark-master
SPARK_MASTER_PORT=7077
SPARK_MASTER_URL=spark://spark-master:7077
SPARK_MASTER_WEBUI_PORT=8080
SPARK_HISTORY_OPTS=-Dspark.history.fs.logDirectory=file:/opt/spark/spark-events -Dspark.history.ui.port=18080
SPARK_DAEMON_MEMORY=2g
```

### 3. Construir y levantar el cluster

```bash
docker compose build
docker compose up -d
docker compose ps
```

---

## Puertos Expuestos

| Servicio | Puerto | URL | Descripcion |
|----------|--------|-----|-------------|
| Spark Master UI | 8080 | http://localhost:8080 | Estado del cluster |
| Spark Master RPC | 7077 | spark://localhost:7077 | Endpoint del master |
| Spark Worker 1 UI | 8081 | http://localhost:8081 | Recursos worker 1 |
| Spark Worker 2 UI | 8082 | http://localhost:8082 | Recursos worker 2 |
| Spark History Server | 18080 | http://localhost:18080 | Historial de jobs |

---

## Uso del Pipeline

### Como funciona (paso a paso)

1. Se descargan datos con `bootstrap_data.py`.
2. `pipeline_batch.py` construye bronze/silver/gold en Parquet.
3. `sql_analytics.py` genera analitica top de paises y rutas.
4. `report_metrics.py` crea reporte de calidad y volumen.

### Ejecutar flujo completo

```bash
# 1) Descargar datasets
make bootstrap

# 2) Ejecutar ETL principal
make submit-pipeline

# 3) Ejecutar analitica SQL
make submit-sql

# 4) Generar reporte final
make report
```

### Salidas principales

- `data/lakehouse/bronze/*`
- `data/lakehouse/silver/*`
- `data/lakehouse/gold/*`
- `data/outputs/sql_results/*`
- `data/outputs/metrics_report.txt`

---

## Verificar que Todo Funciona

### Verificar servicios

```bash
docker compose ps
docker compose logs spark-master
docker compose logs spark-worker-1
docker compose logs spark-worker-2
docker compose logs spark-history
```

### Verificar datos procesados

```bash
# Conteo rapido de carpetas generadas
ls data/lakehouse/bronze
ls data/lakehouse/silver
ls data/lakehouse/gold
```

### Verificar reporte final

```bash
cat data/outputs/metrics_report.txt
```

Debes ver metricas como:

- `bronze_covid_rows`
- `silver_covid_rows`
- `gold_covid_rows`
- `Top country by cases`
- `Top route by frequency`

---

## Configuracion de Seguridad

### Buenas Practicas Implementadas

- Variables de entorno centralizadas en `.env.spark`
- Contenedores aislados en red Docker interna
- Logs de ejecucion en Spark History Server
- Imagen reproducible con dependencias versionadas

### Recomendaciones para Produccion

1. Configurar storage externo (S3/ADLS/GCS) para lakehouse.
2. Integrar catalogo de metadatos (Hive Metastore/Glue).
3. Habilitar monitoreo y alertas (Prometheus + Grafana).
4. Externalizar secretos en gestor seguro.
5. Definir CI/CD con pruebas de jobs Spark.

---

## Desarrollo y Personalizacion

### Agregar nuevas fuentes de datos

1. Edita `configs/data_sources.yml`.
2. Amplia logica de `apps/bootstrap_data.py`.
3. Ajusta transformaciones en `apps/pipeline_batch.py`.

### Personalizar transformaciones

Edita `apps/pipeline_batch.py` para incluir:

- nuevas reglas de limpieza
- enriquecimientos por negocio
- nuevas tablas KPI en capa gold

### Nuevas consultas SQL

1. Agrega queries en `apps/sql_analytics.py`.
2. Exporta salidas nuevas en `data/outputs/sql_results/`.

---

## Comandos Utiles

```bash
# Levantar cluster
docker compose up -d

# Detener cluster
docker compose down

# Rebuild completo
docker compose build --no-cache

# Ejecutar bootstrap
docker compose run --rm spark-master submit /opt/project/apps/bootstrap_data.py --dataset all

# Ejecutar ETL
docker compose run --rm spark-master submit --master spark://spark-master:7077 --deploy-mode client --properties-file /opt/project/conf/spark-defaults.conf /opt/project/apps/pipeline_batch.py
```

---

## Solucion de Problemas

### Spark no levanta

```bash
docker compose logs spark-master
docker compose logs spark-worker-1
```

### Job no aparece en History Server

1. Verifica `spark.eventLog.enabled=true` en `conf/spark-defaults.conf`.
2. Verifica volumen `spark-events` montado en todos los servicios.

### No se descargan datasets

1. Revisa conectividad del host.
2. Ejecuta bootstrap nuevamente.
3. El sistema activara fallback sintetico automaticamente.

---

## Desarrollado por Isaac Haro

**Ingeniero en Sistemas · Full Stack · Automatizacion · Data**

- Email: zackharo1@gmail.com
- WhatsApp: 098805517
- GitHub: https://github.com/ieharo1
- Portafolio: https://ieharo1.github.io/portafolio-isaac.haro/

---

## Licencia

© 2026 Isaac Haro - Todos los derechos reservados.

---

## Acknowledgments

- [Apache Spark](https://spark.apache.org/)
- [Docker](https://www.docker.com/)
- [Our World in Data](https://ourworldindata.org/)
- [OpenFlights](https://openflights.org/data.html)
