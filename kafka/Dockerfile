# syntax=docker/dockerfile:1.6
#
# Брокер Kafka с JMX Exporter (Prometheus javaagent).
# Агент включается через KAFKA_OPTS в docker-compose.yml, конфиг правил —
# monitoring/jmx-exporter/kafka-broker.yml.
FROM confluentinc/cp-kafka:7.7.1

ADD --chmod=644 \
    --checksum=sha256:7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1 \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/1.0.1/jmx_prometheus_javaagent-1.0.1.jar \
    /usr/share/jmx-exporter/jmx_prometheus_javaagent.jar
