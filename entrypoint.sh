#!/usr/bin/env bash
set -euo pipefail

ROLE="${1:-master}"
shift || true

mkdir -p /opt/spark/spark-events /opt/project/data

case "$ROLE" in
  master)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
      --host "${SPARK_MASTER_HOST:-spark-master}" \
      --port "${SPARK_MASTER_PORT:-7077}" \
      --webui-port "${SPARK_MASTER_WEBUI_PORT:-8080}"
    ;;
  worker)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
      --webui-port "${SPARK_WORKER_WEBUI_PORT:-8081}" \
      "${SPARK_MASTER_URL:-spark://spark-master:7077}"
    ;;
  history)
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  submit)
    exec /opt/spark/bin/spark-submit "$@"
    ;;
  *)
    exec "$ROLE" "$@"
    ;;
esac
