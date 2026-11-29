#!/usr/bin/env bash
#
# Создание топиков и ACL на основном и втором (зеркальном) кластерах.
# Запускается one-shot контейнером kafka-init от имени super user "admin".
# Идемпотентен: повторный запуск ничего не ломает.
set -euo pipefail

ADMIN_CONFIG=/etc/kafka/secrets/clients/admin.properties
MAIN=kafka-1:9092,kafka-2:9092,kafka-3:9092
MIRROR=kafka-m1:9092,kafka-m2:9092,kafka-m3:9092

# Надёжность по умолчанию для всех топиков: 3 реплики, min.insync.replicas=2
RF=3
MIN_ISR=2

topic() { # topic <bootstrap> <name> <partitions> [extra --config ...]
    local bs="$1" name="$2" partitions="$3"; shift 3
    kafka-topics --bootstrap-server "$bs" --command-config "$ADMIN_CONFIG" \
        --create --if-not-exists --topic "$name" \
        --partitions "$partitions" --replication-factor "$RF" \
        --config min.insync.replicas="$MIN_ISR" "$@"
}

acl() { # acl <bootstrap> <kafka-acls args...>
    local bs="$1"; shift
    kafka-acls --bootstrap-server "$bs" --command-config "$ADMIN_CONFIG" --add --force "$@" > /dev/null
}

echo "=== Основной кластер: топики ==="
topic "$MAIN" shop-products     3
topic "$MAIN" products-filtered 3
topic "$MAIN" client-requests   3
# Список запрещённых товаров: ключ = product_id, нужна только последняя версия записи
topic "$MAIN" banned-products   1 --config cleanup.policy=compact

echo "=== Второй кластер: топики ==="
# Топики-зеркала (их наполняет MirrorMaker 2, имена сохраняются — IdentityReplicationPolicy)
topic "$MIRROR" products-filtered 3
topic "$MIRROR" client-requests   3
# Рекомендации: ключ = user_id, хранится последняя рекомендация для пользователя
topic "$MIRROR" recommendations   3 --config cleanup.policy=compact

echo "=== Основной кластер: ACL ==="
# SHOP API — пишет только в shop-products
acl "$MAIN" --allow-principal User:shop-api --operation Write --operation Describe --topic shop-products

# CLIENT API — пишет только в client-requests
acl "$MAIN" --allow-principal User:client-api --operation Write --operation Describe --topic client-requests

# CLI управления списком запрещённых товаров
acl "$MAIN" --allow-principal User:banned-cli --operation Read --operation Write --operation Describe --topic banned-products

# Kafka Streams (application.id = banned-filter): читает товары и список запрещённых, пишет отфильтрованные
acl "$MAIN" --allow-principal User:stream-processor --operation Read --operation Describe --topic shop-products --topic banned-products
acl "$MAIN" --allow-principal User:stream-processor --operation Write --operation Describe --topic products-filtered
acl "$MAIN" --allow-principal User:stream-processor --operation All --resource-pattern-type prefixed --topic banned-filter- --group banned-filter
acl "$MAIN" --allow-principal User:stream-processor --operation Read --resource-pattern-type prefixed --group banned-filter
# exactly_once_v2: транзакционный продюсер Kafka Streams
acl "$MAIN" --allow-principal User:stream-processor --operation Write --operation Describe \
    --resource-pattern-type prefixed --transactional-id banned-filter
acl "$MAIN" --allow-principal User:stream-processor --operation IdempotentWrite --cluster

# Kafka Connect: читает отфильтрованные данные и запросы клиентов, служебные топики connect-*
acl "$MAIN" --allow-principal User:connect --operation Read --operation Describe --topic products-filtered --topic client-requests
acl "$MAIN" --allow-principal User:connect --operation All --resource-pattern-type prefixed --topic connect- --group connect-

# MirrorMaker 2 (источник): только чтение реплицируемых топиков
acl "$MAIN" --allow-principal User:mirror-maker --operation Read --operation Describe --operation DescribeConfigs \
    --topic products-filtered --topic client-requests
acl "$MAIN" --allow-principal User:mirror-maker --operation Describe --group '*'
acl "$MAIN" --allow-principal User:mirror-maker --operation Describe --cluster

echo "=== Второй кластер: ACL ==="
# MirrorMaker 2 (приёмник): запись в зеркала и служебные топики mm2-*, heartbeats, main.*
acl "$MIRROR" --allow-principal User:mirror-maker \
    --operation Write --operation Describe --operation Create --operation Alter \
    --operation DescribeConfigs --operation AlterConfigs \
    --topic products-filtered --topic client-requests
acl "$MIRROR" --allow-principal User:mirror-maker --operation All --resource-pattern-type prefixed --topic mm2- --topic main.
acl "$MIRROR" --allow-principal User:mirror-maker --operation All --topic heartbeats
acl "$MIRROR" --allow-principal User:mirror-maker --operation All --group '*'
acl "$MIRROR" --allow-principal User:mirror-maker --operation Describe --operation DescribeConfigs --cluster

# Аналитика: читает зеркала, пишет рекомендации
acl "$MIRROR" --allow-principal User:analytics --operation Read --operation Describe --topic products-filtered --topic client-requests
acl "$MIRROR" --allow-principal User:analytics --operation Write --operation Describe --topic recommendations
acl "$MIRROR" --allow-principal User:analytics --operation Read --resource-pattern-type prefixed --group analytics

# CLIENT API: читает рекомендации
acl "$MIRROR" --allow-principal User:client-api --operation Read --operation Describe --topic recommendations
acl "$MIRROR" --allow-principal User:client-api --operation Read --resource-pattern-type prefixed --group client-api

echo "=== Итог ==="
for bs in "$MAIN" "$MIRROR"; do
    echo "--- $bs"
    kafka-topics --bootstrap-server "$bs" --command-config "$ADMIN_CONFIG" --describe \
        | grep -v '^\s*Topic:.*Partition:' || true
done
echo "Инициализация завершена"
