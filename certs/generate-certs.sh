#!/usr/bin/env bash
#
# Генерация локального CA и сертификатов для брокеров и сервисов платформы.
#
#   bash certs/generate-certs.sh          # создать недостающие сертификаты
#   bash certs/generate-certs.sh --force  # пересоздать всё, включая CA
#
# Результат (каталог certs/, в Git не попадает):
#   ca.crt / ca.key                  — корневой сертификат и ключ локального CA
#   brokers/<host>.p12               — keystore брокера (SAN: <host>, localhost)
#   clients/<name>.p12               — keystore клиента; CN = имя principal для ACL
#   clients/<name>.properties        — конфиг для CLI-утилит Kafka внутри контейнеров
#   credentials                      — пароль keystore
#
# Truststore отдельно не создаётся: брокеры и клиенты используют ca.crt
# напрямую (ssl.truststore.type=PEM).
set -euo pipefail

# Git Bash на Windows иначе превращает "/C=RU/..." в путь к файлу
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")"   # все пути ниже — относительно certs/
PASSWORD="${SSL_PASSWORD:-praktikum-secret}"
DAYS=825
SUBJ_BASE="/C=RU/L=Moscow/O=Praktikum/OU=Marketplace"
# Путь к каталогу certs/ внутри контейнеров
CONTAINER_DIR="/etc/kafka/secrets"

BROKERS=(kafka-1 kafka-2 kafka-3 kafka-m1 kafka-m2 kafka-m3)
# Principal'ы сервисов. guest — клиент без прав, для демонстрации ACL.
CLIENTS=(admin shop-api client-api stream-processor banned-cli connect analytics mirror-maker guest)

if [[ "${1:-}" == "--force" ]]; then
    echo "Удаляю ранее сгенерированные сертификаты"
    rm -rf "brokers" "clients" \
           "ca.crt" "ca.key" "ca.srl" "credentials"
fi

mkdir -p brokers clients
WORK=".work"; mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT

# ---------- CA ----------
if [[ ! -f "ca.key" ]]; then
    echo "Создаю локальный CA"
    openssl req -x509 -newkey rsa:4096 -nodes -sha256 -days 3650 \
        -keyout "ca.key" -out "ca.crt" \
        -subj "$SUBJ_BASE/CN=praktikum-kafka-ca" \
        -addext "basicConstraints=critical,CA:TRUE" \
        -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null
fi

printf '%s' "$PASSWORD" > "credentials"

# issue <name> <out-dir> <extensions>
issue() {
    local name="$1" out="$2" ext="$3"
    if [[ -f "$out/$name.p12" ]]; then
        echo "  $name — уже есть"
        return
    fi
    openssl req -newkey rsa:2048 -nodes -sha256 \
        -keyout "$WORK/$name.key" -out "$WORK/$name.csr" \
        -subj "$SUBJ_BASE/CN=$name" 2>/dev/null
    printf '%s\n' "$ext" > "$WORK/$name.ext"
    openssl x509 -req -sha256 -days "$DAYS" \
        -in "$WORK/$name.csr" -CA "ca.crt" -CAkey "ca.key" -CAcreateserial \
        -extfile "$WORK/$name.ext" -out "$WORK/$name.crt" 2>/dev/null
    openssl pkcs12 -export -name "$name" \
        -in "$WORK/$name.crt" -inkey "$WORK/$name.key" -certfile "ca.crt" \
        -out "$out/$name.p12" -passout "pass:$PASSWORD"
    echo "  $name — создан"
}

echo "Сертификаты брокеров:"
for host in "${BROKERS[@]}"; do
    issue "$host" "brokers" "basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=DNS:$host,DNS:localhost,IP:127.0.0.1"
done

echo "Сертификаты клиентов:"
for name in "${CLIENTS[@]}"; do
    issue "$name" "clients" "basicConstraints=CA:FALSE
keyUsage=critical,digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth"

    cat > "clients/$name.properties" <<EOF
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=$CONTAINER_DIR/ca.crt
ssl.keystore.type=PKCS12
ssl.keystore.location=$CONTAINER_DIR/clients/$name.p12
ssl.keystore.password=$PASSWORD
EOF
done

echo "Готово. CA: certs/ca.crt"
