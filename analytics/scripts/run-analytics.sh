#!/usr/bin/env bash
#
# Цикл аналитики: Spark-задача (HDFS -> аналитика и рекомендации -> HDFS),
# затем публикация рекомендаций из HDFS в Kafka. Повторяется каждые ANALYTICS_INTERVAL_SECONDS.
#   RUN_ONCE=true — выполнить один цикл и выйти.
set -uo pipefail

SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
HDFS_URL="${HDFS_URL:-hdfs://namenode:9000}"
INTERVAL="${ANALYTICS_INTERVAL_SECONDS:-120}"

while true; do
    echo "=== $(date -u +%FT%TZ) Spark: расчёт аналитики и рекомендаций ==="
    if /opt/spark/bin/spark-submit \
        --master "$SPARK_MASTER" \
        --deploy-mode client \
        --driver-memory 512m \
        --executor-memory 512m \
        --conf spark.executor.cores=1 \
        --conf spark.cores.max=2 \
        --conf spark.driver.host="$(hostname)" \
        --conf spark.driver.bindAddress=0.0.0.0 \
        --conf spark.hadoop.dfs.replication=1 \
        --conf spark.sql.shuffle.partitions=4 \
        --class ru.praktikum.analytics.spark.RecommendationJob \
        /app/analytics-spark.jar "$HDFS_URL"; then

        echo "=== $(date -u +%FT%TZ) Публикация рекомендаций в Kafka ==="
        java -jar /app/analytics.jar publish
    else
        echo "Spark-задача завершилась с ошибкой"
    fi

    [[ "${RUN_ONCE:-false}" == "true" ]] && break
    echo "Следующий запуск через ${INTERVAL} с"
    sleep "$INTERVAL"
done
