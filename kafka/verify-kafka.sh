#!/usr/bin/env bash
#
# Проверка кластеров Kafka: TLS, ACL, репликация, дублирование во второй кластер.
#   bash kafka/verify-kafka.sh
set -u   # без pipefail: grep -q закрывает pipe раньше, чем завершится источник
export MSYS_NO_PATHCONV=1   # Git Bash на Windows: не трогать пути внутри контейнера

S=/etc/kafka/secrets
MAIN=kafka-1:9092
MIRROR=kafka-m1:9092
PASS=0; FAIL=0

ok()   { echo "  [OK]   $1"; PASS=$((PASS+1)); }
bad()  { echo "  [FAIL] $1"; FAIL=$((FAIL+1)); }
k()    { docker exec -i -e KAFKA_OPTS= kafka-1 "$@"; }   # без JMX-агента брокера

produce() { # produce <bootstrap> <client> <topic> <message>
    echo "$4" | k kafka-console-producer --bootstrap-server "$1" --topic "$3" \
        --producer.config "$S/clients/$2.properties" --producer-property acks=all 2>&1
}

consume() { # consume <bootstrap> <client> <topic> <group>
    k kafka-console-consumer --bootstrap-server "$1" --topic "$3" --group "$4" \
        --consumer.config "$S/clients/$2.properties" --from-beginning --timeout-ms 15000 2>/dev/null
}

echo "1. TLS"
if k bash -c "printf 'security.protocol=SSL\nssl.truststore.type=PEM\nssl.truststore.location=$S/ca.crt\n' > /tmp/nocert.properties
              timeout 20 kafka-broker-api-versions --bootstrap-server $MAIN --command-config /tmp/nocert.properties" 2>&1 \
        | grep -qiE 'SslAuthenticationException|handshake|Failed authentication'; then
    ok "клиент без сертификата отклонён (mTLS обязателен)"
else
    bad "клиент без сертификата смог подключиться"
fi
if k bash -c "timeout 20 kafka-broker-api-versions --bootstrap-server $MAIN" 2>&1 | grep -qiE 'disconnected|timed out|Timed out|Exception'; then
    ok "PLAINTEXT-подключение не работает"
else
    bad "PLAINTEXT-подключение работает"
fi

echo "2. ACL"
if produce $MAIN shop-api shop-products '{"note":"acl-test: без product_id, фильтр отбросит"}' | grep -q 'Authorization'; then
    bad "shop-api не может писать в shop-products"
else
    ok "shop-api пишет в shop-products"
fi
if produce $MAIN guest shop-products '{"product_id":"intruder"}' | grep -q 'TopicAuthorizationException'; then
    ok "guest не может писать в shop-products"
else
    bad "guest смог записать в shop-products"
fi
if produce $MAIN client-api shop-products '{"product_id":"intruder"}' | grep -q 'TopicAuthorizationException'; then
    ok "client-api не может писать в shop-products"
else
    bad "client-api смог записать в shop-products"
fi
if produce $MAIN shop-api client-requests '{"x":1}' | grep -q 'TopicAuthorizationException'; then
    ok "shop-api не может писать в client-requests"
else
    bad "shop-api смог записать в client-requests"
fi

echo "3. Репликация"
desc=$(k kafka-topics --bootstrap-server $MAIN --command-config $S/clients/admin.properties --describe 2>/dev/null)
for t in shop-products products-filtered client-requests banned-products; do
    if echo "$desc" | grep -E "^Topic: $t\s" | grep -q 'ReplicationFactor: 3' \
       && echo "$desc" | grep -E "^Topic: $t\s" | grep -q 'min.insync.replicas=2'; then
        ok "$t: RF=3, min.insync.replicas=2"
    else
        bad "$t: неверные настройки репликации"
    fi
done

echo "4. Дублирование во второй кластер (MirrorMaker 2)"
marker="mirror-check-$(date +%s)"
produce $MAIN client-api client-requests "{\"event_id\":\"$marker\",\"user_id\":\"verify-script\",\"type\":\"SEARCH\",\"query\":\"mirror-check\",\"timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" > /dev/null
sleep 10
if consume $MIRROR analytics client-requests "analytics-verify-$marker" | grep -q "$marker"; then
    ok "сообщение из основного кластера появилось во втором"
else
    bad "сообщение не дошло до второго кластера"
fi
mdesc=$(k kafka-topics --bootstrap-server $MIRROR --command-config $S/clients/admin.properties --describe --topic client-requests 2>/dev/null)
if echo "$mdesc" | grep -q 'ReplicationFactor: 3' && echo "$mdesc" | grep -q 'min.insync.replicas=2'; then
    ok "второй кластер: client-requests RF=3, min.insync.replicas=2"
else
    bad "второй кластер: неверные настройки репликации"
fi

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
