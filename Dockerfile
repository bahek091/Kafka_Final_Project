# syntax=docker/dockerfile:1
#
# Сборка всех Java-сервисов одним Maven-проектом и отдельный образ на каждый сервис:
#   docker build --target stream-processor -t marketplace/stream-processor .
# В docker-compose.yml цель указывается в build.target.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -DskipTests package

FROM eclipse-temurin:17-jre AS runtime
WORKDIR /app
# Сертификаты монтируются в /app/certs (CERTS_DIR по умолчанию = certs)
ENV CERTS_DIR=/app/certs

FROM runtime AS shop-api
COPY --from=build /src/shop-api/target/shop-api.jar app.jar
COPY data ./data
ENTRYPOINT ["java", "-jar", "app.jar"]
CMD ["data/products.json"]

FROM runtime AS stream-processor
COPY --from=build /src/stream-processor/target/stream-processor.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
CMD ["filter"]

FROM runtime AS client-api
COPY --from=build /src/client-api/target/client-api.jar app.jar
# Хранилище (файл Kafka Connect) монтируется в /app/connect-output
ENTRYPOINT ["java", "-jar", "app.jar"]

# Consumer аналитики: Kafka (второй кластер) -> HDFS
FROM runtime AS analytics
COPY --from=build /src/analytics/target/analytics.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
CMD ["loader"]

# Цикл аналитики: spark-submit (драйвер) + публикация рекомендаций в Kafka
FROM apache/spark:3.5.3-java17 AS analytics-job
WORKDIR /app
ENV CERTS_DIR=/app/certs
COPY --from=build /src/analytics-spark/target/analytics-spark.jar /app/analytics-spark.jar
COPY --from=build /src/analytics/target/analytics.jar /app/analytics.jar
COPY analytics/scripts/run-analytics.sh /app/run-analytics.sh
ENTRYPOINT ["bash", "/app/run-analytics.sh"]
