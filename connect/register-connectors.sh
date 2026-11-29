#!/usr/bin/env bash
#
# Регистрация (или обновление) коннекторов Kafka Connect из connect/connectors/*.json.
# Имя коннектора = имя файла. PUT /connectors/<name>/config идемпотентен.
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
DIR="$(dirname "$0")/connectors"

echo "Жду Kafka Connect на $CONNECT_URL ..."
until curl -sf "$CONNECT_URL/connectors" > /dev/null; do sleep 3; done

for f in "$DIR"/*.json; do
    name="$(basename "$f" .json)"
    code=$(curl -s -o /tmp/resp.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
        --data @"$f" "$CONNECT_URL/connectors/$name/config")
    if [[ "$code" == 200 || "$code" == 201 ]]; then
        echo "  $name — зарегистрирован ($code)"
    else
        echo "  $name — ошибка $code: $(cat /tmp/resp.json)"
        exit 1
    fi
done

sleep 5
for f in "$DIR"/*.json; do
    name="$(basename "$f" .json)"
    echo "  $name: $(curl -s "$CONNECT_URL/connectors/$name/status")"
done
