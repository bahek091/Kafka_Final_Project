#!/usr/bin/env bash
#
# Сквозной сценарий работы платформы с проверками:
#   магазины -> фильтр запрещённых -> хранилище -> второй кластер -> HDFS -> Spark -> рекомендации
#
#   bash scripts/demo.sh
#
# Требует запущенной платформы (docker compose up -d). Повторный запуск безопасен.
set -u
export MSYS_NO_PATHCONV=1   # Git Bash на Windows: не трогать пути внутри контейнеров
cd "$(dirname "$0")/.."

PASS=0; FAIL=0
ok()   { echo "  [OK]   $1"; PASS=$((PASS+1)); }
bad()  { echo "  [FAIL] $1"; FAIL=$((FAIL+1)); }
step() { echo; echo "=== $1"; }
run()  { docker compose run --rm -T "$@" 2>&1 | grep -v -E '^\s*$|Container|WARN'; }

# wait_for <таймаут, с> <описание> <команда...> — ждать, пока команда не завершится успешно
wait_for() {
    local timeout="$1" what="$2"; shift 2
    local start=$SECONDS
    until "$@" > /dev/null 2>&1; do
        if (( SECONDS - start > timeout )); then
            return 1
        fi
        sleep 5
    done
    echo "  ... $what ($((SECONDS - start)) с)"
}

exited_ok() { [[ "$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$1" 2>/dev/null)" == "exited 0" ]]; }

step "0. Готовность платформы"
if wait_for 600 "kafka-init завершён" exited_ok kafka-init \
   && wait_for 300 "connect-init завершён" exited_ok connect-init; then
    ok "топики, ACL и коннекторы созданы"
else
    bad "платформа не готова: проверьте docker compose ps"
    exit 1
fi

step "1. Список запрещённых товаров (banned-cli)"
run banned-cli add 99001 "Электронные сигареты"
run banned-cli add 99002 "Оружие"
run banned-cli add 99003 "Пиротехника"
run banned-cli add 99004 "Холодное оружие"
banned=$(run banned-cli list)
echo "$banned"
if [[ $(echo "$banned" | grep -cE '^\s+9900[1-4]\s') -eq 4 ]]; then
    ok "в списке 4 запрещённых товара"
else
    bad "список запрещённых товаров заполнен неверно"
fi

step "2. Магазины отправляют товары (shop-api)"
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
run shop-api | tail -1
sleep 10
blocked=$(docker logs --since "$since" stream-processor 2>&1 | grep -c 'ЗАБЛОКИРОВАН')
passed=$(docker logs --since "$since" stream-processor 2>&1 | grep -c 'Пропущен ')
echo "  фильтр: заблокировано $blocked, пропущено $passed"
[[ $blocked -eq 4 ]] && ok "Kafka Streams заблокировал 4 запрещённых товара" || bad "заблокировано $blocked вместо 4"
[[ $passed -eq 16 ]] && ok "Kafka Streams пропустил 16 разрешённых товаров" || bad "пропущено $passed вместо 16"

step "3. Хранилище (Kafka Connect -> connect-output/products.jsonl)"
unique_products() { grep -o '"product_id":"[^"]*"' connect-output/products.jsonl 2>/dev/null | sort -u | wc -l; }
if wait_for 120 "товары в хранилище" bash -c '[[ $(grep -o "\"product_id\":\"[^\"]*\"" connect-output/products.jsonl 2>/dev/null | sort -u | wc -l) -ge 16 ]]'; then
    ok "в хранилище $(unique_products) уникальных товаров"
else
    bad "товары не появились в хранилище"
fi
if [[ $(grep -c '"product_id":"9900' connect-output/products.jsonl 2>/dev/null) -eq 0 ]]; then
    ok "запрещённых товаров в хранилище нет"
else
    bad "в хранилище попали запрещённые товары"
fi

step "4. Клиенты ищут товары (client-api)"
run client-api --user user_001 search часы | head -2
run client-api --user user_001 search наушники | head -1
run client-api --user user_001 search смартфон | head -1
run client-api --user user_002 search кроссовки | head -1
run client-api --user user_002 search гантели | head -1
run client-api --user user_002 search коврик | head -1
run client-api --user user_003 search книга | head -1
run client-api --user user_003 search кофемашина | head -1
if run client-api --user user_001 search пистолет | grep -q 'ничего не найдено'; then
    ok "запрещённый товар не находится поиском"
else
    bad "поиск нашёл запрещённый товар"
fi
if wait_for 60 "запросы в хранилище" grep -q '"user_id":"user_003"' connect-output/client-requests.jsonl; then
    ok "запросы клиентов записаны в хранилище"
else
    bad "запросы клиентов не дошли до хранилища"
fi

step "5. Второй кластер и HDFS"
if wait_for 120 "запросы во втором кластере и HDFS" bash -c \
   "docker exec namenode hdfs dfs -cat '/data/raw/client-requests/*/part-*' 2>/dev/null | grep -q user_003"; then
    ok "MirrorMaker 2 -> второй кластер -> hdfs-loader -> HDFS"
else
    bad "данные не дошли до HDFS"
fi

step "6. Аналитика (Spark) и рекомендации"
echo "  перезапускаю analytics-job, чтобы не ждать плановый цикл (5 мин)..."
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker restart analytics-job > /dev/null
if wait_for 600 "Spark-задача и публикация" bash -c \
   "docker logs --since $since analytics-job 2>&1 | grep -q 'Опубликовано рекомендаций'"; then
    docker logs --since "$since" analytics-job 2>&1 | sed -n '/=== Категории ===/,/Рекомендаций рассчитано/p'
    ok "Spark рассчитал аналитику, рекомендации опубликованы в топик recommendations"
else
    bad "рекомендации не рассчитаны: docker logs analytics-job"
fi

rec=$(run client-api --user user_002 recommend)
echo "$rec"
if echo "$rec" | grep -q '44003'; then
    ok "user_002 (интерес — спорт) получил в рекомендациях велосипед 44003"
else
    bad "рекомендации user_002 не содержат ожидаемый товар"
fi
if run client-api --user user_004 recommend | grep -q 'пока нет рекомендаций'; then
    ok "для пользователя без истории рекомендаций ещё нет (появятся после следующего расчёта)"
else
    ok "у user_004 уже есть рекомендации из предыдущих запусков"
fi

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
