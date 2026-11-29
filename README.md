# Аналитическая платформа маркетплейса «Покупай выгодно»

Итоговый проект курса по Apache Kafka. Платформа собирает данные о товарах магазинов и действиях
клиентов, отфильтровывает запрещённые товары, складывает данные в хранилище и Data Lake, считает
аналитику и персональные рекомендации. Весь стек запускается одной командой в Docker Compose.

## Содержание

- [Архитектура](#архитектура)
- [Технологии](#технологии)
- [Быстрый старт](#быстрый-старт)
- [Проверка работы по критериям](#проверка-работы-по-критериям)
- [Реализация](#реализация)
- [Структура проекта](#структура-проекта)
- [Порты и веб-интерфейсы](#порты-и-веб-интерфейсы)
- [Решение проблем](#решение-проблем)

## Архитектура

```mermaid
flowchart LR
    subgraph SRC[Источники данных]
        SHOP[SHOP API<br/>shop-api]
        CLIENT[CLIENT API<br/>client-api]
        BAN[CLI запрещённых товаров<br/>banned-cli]
    end

    subgraph MAIN[Kafka: основной кластер, 3 брокера, TLS + ACL]
        T1[(shop-products)]
        T2[(banned-products<br/>compact)]
        T3[(products-filtered)]
        T4[(client-requests)]
    end

    SP[Kafka Streams<br/>stream-processor]
    CONNECT[Kafka Connect<br/>FileStreamSink]
    FILES[[connect-output/*.jsonl<br/>хранилище]]
    MM2[MirrorMaker 2]

    subgraph MIRROR[Kafka: второй кластер, 3 брокера, TLS + ACL]
        M3[(products-filtered)]
        M4[(client-requests)]
        M5[(recommendations<br/>compact)]
    end

    subgraph AN[Аналитика]
        LOADER[Consumer<br/>hdfs-loader]
        HDFS[(HDFS)]
        SPARK[Spark<br/>RecommendationJob]
        PUB[Producer<br/>publisher]
    end

    MON[Prometheus + Grafana<br/>+ Alertmanager]

    SHOP --> T1
    BAN --> T2
    T1 --> SP
    T2 -. GlobalKTable .-> SP
    SP --> T3
    CLIENT --> T4
    T3 --> CONNECT
    T4 --> CONNECT
    CONNECT --> FILES
    FILES -. поиск .-> CLIENT
    T3 --> MM2
    T4 --> MM2
    MM2 --> M3
    MM2 --> M4
    M3 --> LOADER
    M4 --> LOADER
    LOADER --> HDFS
    HDFS <--> SPARK
    HDFS --> PUB
    PUB --> M5
    M5 -. рекомендации .-> CLIENT
    MAIN -. JMX .-> MON
    MIRROR -. JMX .-> MON
```

Путь данных:

1. **SHOP API** читает товары из [data/products.json](data/products.json) и отправляет их в `shop-products`.
2. **Потоковая обработка** (Kafka Streams) сверяет каждый товар со списком запрещённых
   (`banned-products`) и пропускает в `products-filtered` только разрешённые.
3. **CLIENT API** ищет товары по названию и показывает рекомендации. Каждый запрос клиента
   отправляется в `client-requests`.
4. **Kafka Connect** пишет `products-filtered` и `client-requests` в файлы. Это хранилище для
   отладки, по нему же работает поиск в CLIENT API.
5. **MirrorMaker 2** дублирует `products-filtered` и `client-requests` во второй кластер.
6. **Аналитика** читает второй кластер и складывает данные в HDFS. Spark считает отчёты и
   рекомендации, а отдельный producer публикует рекомендации в `recommendations` второго кластера.
7. **Мониторинг**: JMX Exporter на всех 6 брокерах, Prometheus, дашборд Grafana, Alertmanager
   с алертом на падение брокера.

## Технологии

| Область | Технология | Версия |
|---|---|---|
| Язык и сборка | Java (Maven, многомодульный проект) | Java 17, Maven 3.9 |
| Брокер сообщений | Apache Kafka (Confluent Platform), режим KRaft без ZooKeeper | Kafka 3.7 / CP 7.7.1 |
| Безопасность | TLS с обязательным клиентским сертификатом (mTLS), ACL (`StandardAuthorizer`) | — |
| Дублирование данных | MirrorMaker 2 | Kafka 3.7 |
| Потоковая обработка | Kafka Streams (exactly-once v2) | 3.7.1 |
| Хранилище | Kafka Connect, FileStreamSinkConnector | CP 7.7.1 |
| Data Lake | HDFS (namenode + datanode) | Hadoop 3.2.1 |
| Аналитика | Apache Spark (standalone: master + worker) | 3.5.3 |
| Мониторинг | JMX Exporter, Prometheus, Grafana, Alertmanager | 1.0.1 / 2.54 / 11.2 / 0.27 |
| Инфраструктура | Docker Compose, многоэтапный Dockerfile | Compose v2 |
| Библиотеки | kafka-clients, Jackson, SLF4J + Logback, JUnit 5 | — |

## Запуск


### 1. Сгенерировать сертификаты

```bash
bash certs/generate-certs.sh
```

Скрипт создаёт локальный CA (`certs/ca.crt`, `certs/ca.key`), keystore для 6 брокеров и 9 клиентов
и конфиги для CLI-утилит Kafka.


### 2. Запустить платформу

```bash
docker compose up -d --build
```

При запуске
автоматически выполняются:

- старт двух кластеров Kafka; брокер считается готовым, когда его `BrokerState` = RUNNING;
- `kafka-init` создаёт топики и ACL на обоих кластерах (около 3 минут, контейнер завершается с кодом 0);
- `connect-init` регистрирует коннекторы Kafka Connect;
- запуск MirrorMaker 2, Kafka Streams, загрузчика в HDFS, Spark и мониторинга.

Состояние сервисов:

```bash
docker compose ps
```

Когда `kafka-init` и `connect-init` в статусе `Exited (0)`, а остальные `Up`/`healthy`,
платформа готова.

### 3. Прогнать сценарий

Весь сценарий одной командой, с проверкой результата на каждом шаге:

```bash
bash scripts/demo.sh
```

Скрипт заполняет список запрещённых товаров, отправляет товары, выполняет поисковые запросы
клиентов, проверяет фильтрацию, хранилище, второй кластер и HDFS, запускает расчёт Spark и
проверяет рекомендации. В конце выводится итог `OK=12 FAIL=0`.

Те же шаги вручную. Утилиты `shop-api`, `banned-cli` и `client-api` запускаются по требованию
(профиль `apps`):

```bash
# 3.1. Заполнить список запрещённых товаров
docker compose run --rm banned-cli add 99001 "Электронные сигареты"
docker compose run --rm banned-cli add 99002 "Оружие"
docker compose run --rm banned-cli add 99003 "Пиротехника"
docker compose run --rm banned-cli add 99004 "Холодное оружие"
docker compose run --rm banned-cli list

# 3.2. Магазины отправляют товары (20 шт., из них 4 запрещённых)
docker compose run --rm shop-api
docker logs stream-processor | grep -E "ЗАБЛОКИРОВАН|Пропущен"

# 3.3. Клиенты ищут товары
docker compose run --rm client-api --user user_001 search часы
docker compose run --rm client-api --user user_001 search наушники
docker compose run --rm client-api --user user_002 search кроссовки
docker compose run --rm client-api --user user_002 search гантели
docker compose run --rm client-api --user user_003 search книга

# 3.4. Через несколько минут (цикл аналитики раз в 5 минут) — рекомендации
docker logs -f analytics-job        # дождаться строки «Опубликовано рекомендаций»
docker compose run --rm client-api --user user_002 recommend
```

Без аргументов `client-api` запускается в интерактивном режиме
(`docker compose run --rm client-api --user user_001`), команды: `search <название>`,
`recommend`, `help`, `exit`.

### Запуск Java-сервисов с хоста (необязательно)

```bash
mvn clean package
java -jar shop-api/target/shop-api.jar data/products.json
java -jar stream-processor/target/stream-processor.jar banned list
java -jar client-api/target/client-api.jar --user user_001 search часы
```

С хоста сервисы подключаются к брокерам через `localhost:19093,29093,39093` (основной кластер)
и `localhost:19193,29193,39193` (второй). Сертификаты по умолчанию берутся из `certs/`.

### Остановка

```bash
docker compose down        # остановить, данные Kafka и HDFS сохранятся
docker compose down -v     # остановить и удалить все данные
rm -f connect-output/*.jsonl   # очистить файловое хранилище (каталог хоста, -v его не трогает)
```

## Проверка работы по критериям

### Kafka передаёт данные между сервисами; TLS, ACL, репликация, второй кластер

Автоматическая проверка (12 проверок):

```bash
bash kafka/verify-kafka.sh
```

Что проверяется:

- **TLS.** Клиент без сертификата получает `SslAuthenticationException` (`bad_certificate`),
  PLAINTEXT-подключение не работает.
- **ACL.** `shop-api` пишет в `shop-products`, а `guest` (сертификат без прав) и `client-api`
  получают `TopicAuthorizationException` при записи в этот топик.
- **Репликация.** У всех топиков `ReplicationFactor: 3` и `min.insync.replicas=2`.
- **Второй кластер.** Сообщение, записанное в основной кластер, появляется во втором.

Вручную:

```bash
# Топики и настройки репликации
docker exec -e KAFKA_OPTS= kafka-1 kafka-topics --bootstrap-server kafka-1:9092 \
  --command-config /etc/kafka/secrets/clients/admin.properties --describe

# Список ACL
docker exec -e KAFKA_OPTS= kafka-1 kafka-acls --bootstrap-server kafka-1:9092 \
  --command-config /etc/kafka/secrets/clients/admin.properties --list
```

> `-e KAFKA_OPTS=` обязателен для CLI внутри контейнера брокера: иначе утилита попытается поднять
> JMX-агент брокера на уже занятом порту 7071. На Git Bash (Windows) перед командами с путями
> внутри контейнера выполните `export MSYS_NO_PATHCONV=1`.

### Фильтрация запрещённых товаров

```bash
docker logs stream-processor | grep ЗАБЛОКИРОВАН
grep -c '"product_id":"9900' connect-output/products.jsonl     # 0
```

Изменения списка действуют сразу, без перезапуска:
`docker compose run --rm banned-cli add 66001 "тест"`, затем снова `shop-api`. Товар `66001`
больше не попадёт в `products-filtered`. Снять запрет: `banned-cli remove 66001`.

### Данные после фильтрации попадают в систему хранения

```bash
curl -s "http://localhost:8083/connectors?expand=status"       # оба коннектора RUNNING
cat connect-output/products.jsonl                               # только разрешённые товары
cat connect-output/client-requests.jsonl                        # запросы клиентов
```

### Аналитическая обработка и рекомендации в отдельном топике

```bash
docker logs analytics-job          # отчёты Spark: категории, популярные товары, интересы, рекомендации
docker exec namenode hdfs dfs -ls -R /data                      # сырые данные и результаты в HDFS

# Топик рекомендаций во втором кластере
docker exec -e KAFKA_OPTS= kafka-m1 kafka-console-consumer --bootstrap-server kafka-m1:9092 \
  --topic recommendations --from-beginning --timeout-ms 10000 --property print.key=true \
  --consumer.config /etc/kafka/secrets/clients/admin.properties
```

Веб-интерфейсы: HDFS — http://localhost:9870, Spark — http://localhost:8090.

### Мониторинг

- **Prometheus**, http://localhost:9090 → Status → Targets: 6 брокеров в статусе `UP`.
- **Grafana**, http://localhost:3030 (`admin`/`admin`): дашборд «Kafka: обзор кластеров»,
  он открывается на главной.
- **Alertmanager**, http://localhost:9093.

Проверка алерта на падение брокера:

```bash
docker stop kafka-2
# в течение 1–1,5 минуты (сбор метрик 15 с + условие алерта 30 с + группировка Alertmanager):
# алерт KafkaBrokerDown в Prometheus (Alerts) и Alertmanager, оповещение доставлено получателю
docker logs alert-webhook | grep -E '"status"|"summary"'
docker start kafka-2               # ~1 мин спустя придёт оповещение со status=resolved
```

> При первом запуске стека Prometheus стартует раньше брокеров, поэтому в логе `alert-webhook`
> могут быть оповещения `KafkaBrokerDown` и `resolved` за время старта. Это ожидаемо.

### Модульные тесты

```bash
mvn clean verify                   # 21 тест, включая TopologyTestDriver и локальный Spark
```

## Реализация

### Безопасность: TLS и ACL

- [certs/generate-certs.sh](certs/generate-certs.sh) создаёт собственный CA и подписывает им
  сертификаты. В SAN брокерских сертификатов указаны имя хоста и `localhost`, поэтому проверка
  имени хоста (`ssl.endpoint.identification.algorithm=https`) работает и в Docker, и с хоста.
- Все слушатели брокеров работают по SSL: межброкерский, клиентский, внешний и контроллерный.
  `ssl.client.auth=required` требует сертификат от каждого клиента.
- Truststore — сам `ca.crt` в формате PEM (`ssl.truststore.type=PEM`), JKS не нужен.
- Principal для ACL — CN сертификата (`ssl.principal.mapping.rules=RULE:^CN=([^,]+),.*$/$1/`).
- `StandardAuthorizer` с `allow.everyone.if.no.acl.found=false`: всё, что не разрешено явно,
  запрещено. Суперпользователи — брокеры и `admin`.

ACL ([kafka/init/init-kafka.sh](kafka/init/init-kafka.sh)), принцип минимальных прав:

| Principal | Кластер | Права |
|---|---|---|
| `shop-api` | основной | Write `shop-products` |
| `banned-cli` | основной | Read/Write `banned-products` |
| `stream-processor` | основной | Read `shop-products`, `banned-products`; Write `products-filtered`; группы, служебные топики и transactional id с префиксом `banned-filter` |
| `client-api` | основной / второй | Write `client-requests` / Read `recommendations` |
| `connect` | основной | Read `products-filtered`, `client-requests`; служебные топики и группы `connect-*` |
| `mirror-maker` | основной | только Read/Describe реплицируемых топиков |
| `mirror-maker` | второй | Write в зеркала, служебные топики `mm2-*`, `heartbeats` |
| `analytics` | второй | Read `products-filtered`, `client-requests`; Write `recommendations` |
| `guest` | — | прав нет (для демонстрации отказа) |

### Топики и отказоустойчивость

| Топик | Кластер | Партиции | Настройки | Ключ |
|---|---|---|---|---|
| `shop-products` | основной | 3 | — | `product_id` |
| `banned-products` | основной | 1 | `cleanup.policy=compact` | `product_id` |
| `products-filtered` | оба | 3 | — | `product_id` |
| `client-requests` | оба | 3 | — | `user_id` |
| `recommendations` | второй | 3 | `cleanup.policy=compact` | `user_id` |

- У всех топиков `replication.factor=3` и `min.insync.replicas=2`. Продюсеры пишут с `acks=all`
  и идемпотентностью, поэтому подтверждённая запись есть минимум на двух брокерах. Кластер
  продолжает принимать запись при отказе одного брокера; это проверено остановкой `kafka-3`.
- `unclean.leader.election.enable=false`, автосоздание топиков выключено.
- Compacted-топики хранят последнее значение по ключу: актуальный список запрещённых товаров и
  последние рекомендации пользователя. Удаление записи — tombstone (`null`).

### Дублирование во второй кластер

MirrorMaker 2 в dedicated-режиме ([mirror-maker/mm2.properties](mirror-maker/mm2.properties)):

- реплицирует только `products-filtered` и `client-requests`, только в направлении `main → mirror`;
- `IdentityReplicationPolicy`: имена топиков во втором кластере те же;
- служебный топик `offset-syncs` хранится во втором кластере, поэтому в основном у MirrorMaker
  только права на чтение;
- пароль keystore читается из файла через `FileConfigProvider`, а не хранится в конфиге.

### SHOP API ([shop-api](shop-api/))

[ShopApiApp](shop-api/src/main/java/ru/praktikum/shop/ShopApiApp.java) читает JSON-массив товаров,
проверяет `product_id`, `store_id` и отсутствие повторов, затем отправляет товары в `shop-products`
с ключом `product_id`: все версии товара попадают в одну партицию и обрабатываются по порядку.

### Потоковая обработка ([stream-processor](stream-processor/))

[BannedFilterTopology](stream-processor/src/main/java/ru/praktikum/streams/BannedFilterTopology.java):

```
shop-products ─► проверка записи ─► leftJoin(GlobalKTable banned-products) ─► нет в списке? ─► products-filtered
```

- Список запрещённых — `GlobalKTable` из compacted-топика. Он полностью реплицируется на каждый
  экземпляр приложения, поэтому join не требует совпадения партиций, а изменения списка
  применяются сразу.
- Join идёт по `product_id` из тела сообщения, а не по ключу: магазин не обойдёт фильтр,
  отправив товар с другим ключом.
- `processing.guarantee=exactly_once_v2`. Битые сообщения пишутся в лог и пропускаются
  (`LogAndContinueExceptionHandler`), обработка не останавливается.
- [BannedCli](stream-processor/src/main/java/ru/praktikum/streams/BannedCli.java):
  `banned add <id> [причина]`, `banned remove <id>` (tombstone), `banned list`
  (свёртка compacted-топика).

### Хранилище: Kafka Connect

Базовый вариант задания. Два коннектора `FileStreamSinkConnector`
([connect/connectors](connect/connectors/)) с `StringConverter` пишут JSON как есть, по одной
записи на строку:

- `products-filtered` → `connect-output/products.jsonl`. Чтение с `isolation.level=read_committed`:
  видны только подтверждённые транзакции Kafka Streams;
- `client-requests` → `connect-output/client-requests.jsonl`.

Коннекторы регистрирует [connect/register-connectors.sh](connect/register-connectors.sh) через
`PUT /connectors/<name>/config`, повторный запуск безопасен.

### CLIENT API ([client-api](client-api/))

- `search <название>` ищет по хранилищу без учёта регистра. Файл только дописывается, поэтому
  для каждого `product_id` берётся последняя версия.
- `recommend` читает рекомендации пользователя из compacted-топика `recommendations` второго
  кластера.
- Каждый запрос отправляется в `client-requests` как `ClientEvent`: пользователь, тип, текст
  запроса и показанные товары (`product_ids`). По этим данным считается аналитика.

### Аналитика ([analytics](analytics/), [analytics-spark](analytics-spark/))

- **Consumer** ([HdfsLoader](analytics/src/main/java/ru/praktikum/analytics/HdfsLoader.java))
  читает второй кластер и пишет партии в `/data/raw/<topic>/dt=YYYY-MM-DD/part-*.jsonl`. Файл
  сначала пишется во временный и затем атомарно переименовывается, offset коммитится только после
  этого (at-least-once, без недописанных файлов).
- **Spark** ([RecommendationJob](analytics-spark/src/main/java/ru/praktikum/analytics/spark/RecommendationJob.java))
  читает сырые данные и пишет в `/data/analytics/`:
  - `category_stats` — товары, цены и просмотры по категориям;
  - `top_products` — популярность товаров;
  - `user_interests` — интерес пользователя к категориям;
  - `recommendations` — top-5 на пользователя. Кандидаты: товары интересных пользователю категорий
    (score = 10 × интерес + популярность) и общий топ популярных для новых пользователей.
    Уже просмотренные товары исключаются, score нормируется в [0; 1].
- **Producer** ([RecommendationPublisher](analytics/src/main/java/ru/praktikum/analytics/RecommendationPublisher.java))
  публикует рекомендации из HDFS в `recommendations` с ключом `user_id`.
- Контейнер `analytics-job` раз в 5 минут выполняет `spark-submit` на Spark-кластер, затем
  публикацию ([run-analytics.sh](analytics/scripts/run-analytics.sh)).

Spark-задача собрана отдельным тонким jar (Spark в scope `provided`), без собственных Jackson и
Kafka, чтобы не конфликтовать с библиотеками Spark.

### Мониторинг

- **JMX Exporter** подключён javaagent'ом к каждому брокеру через собственный образ
  [kafka/Dockerfile](kafka/Dockerfile); jar скачивается с проверкой sha256. Правила экспорта в
  [kafka-broker.yml](monitoring/jmx-exporter/kafka-broker.yml): трафик по топикам и брокерам,
  репликация, контроллер KRaft, задержки запросов, состояние брокера, JVM. Экспортируются только
  нужные гистограммы `RequestMetrics`: Kafka считает перцентили при каждом чтении, и полный
  экспорт замедлял сбор метрик до 7–10 секунд.
- **Prometheus** собирает метрики обоих кластеров с метками `cluster` и `instance`.
  Правила алертов в [alerts.yml](monitoring/prometheus/alerts.yml):

  | Алерт | Условие | Важность |
  |---|---|---|
  | `KafkaBrokerDown` | брокер недоступен > 30 с | critical |
  | `KafkaClusterDegraded` | в кластере работает < 3 брокеров | warning |
  | `KafkaUnderReplicatedPartitions` | есть недореплицированные партиции > 1 мин | warning |
  | `KafkaOfflinePartitions` | есть партиции без лидера | critical |
  | `KafkaNoActiveController` | активных контроллеров ≠ 1 | critical |

- **Alertmanager** ([alertmanager.yml](monitoring/alertmanager/alertmanager.yml)) группирует
  алерты по кластеру и отправляет их webhook'ом в сервис `alert-webhook`, который записывает
  каждое оповещение в лог, включая `resolved`. Пока брокер недоступен, предупреждение о
  деградации кластера подавляется. Telegram подключается добавлением ещё одного получателя
  (`telegram_configs`).
- **Grafana**: источник данных и дашборд
  [kafka-overview.json](monitoring/grafana/dashboards/kafka-overview.json) создаются
  автоматически при старте. На дашборде: брокеры онлайн, активный контроллер,
  недореплицированные и offline-партиции, активные алерты, сообщения в секунду по топикам,
  трафик брокеров, задержка Produce p99, запросы по типам, партиции и лидеры, ISR, JVM heap,
  загрузка потоков обработки. Фильтр по кластеру.

## Структура проекта

```
├── docker-compose.yml           # весь стек
├── Dockerfile                   # многоэтапная сборка Java-сервисов (цель на каждый сервис)
├── pom.xml                      # родительский Maven-проект
├── certs/generate-certs.sh      # CA и сертификаты (результат в Git не попадает)
├── scripts/demo.sh              # сквозной сценарий с проверками
├── data/products.json           # товары магазинов (20 шт.)
├── kafka/
│   ├── Dockerfile               # cp-kafka + JMX Exporter
│   ├── init/init-kafka.sh       # топики и ACL обоих кластеров
│   └── verify-kafka.sh          # проверка TLS, ACL, репликации, зеркалирования
├── mirror-maker/mm2.properties
├── connect/                     # коннекторы и скрипт их регистрации
├── connect-output/              # хранилище (файлы Kafka Connect)
├── monitoring/                  # jmx-exporter, prometheus, alertmanager, grafana
├── common/                      # модели (Product, ClientEvent, ...), JSON, фабрика Kafka-клиентов
├── shop-api/                    # SHOP API
├── client-api/                  # CLIENT API
├── stream-processor/            # фильтр на Kafka Streams и CLI списка запрещённых
├── analytics/                   # Consumer в HDFS и Producer рекомендаций
└── analytics-spark/             # Spark-задача
```

Java-код в пакете `ru.praktikum`. Общие настройки подключения ([KafkaSettings](common/src/main/java/ru/praktikum/common/kafka/KafkaSettings.java))
берутся из переменных окружения с префиксом `KAFKA_` (основной кластер) и `KAFKA_MIRROR_` (второй):
`BOOTSTRAP_SERVERS`, `SSL_CA_LOCATION`, `SSL_KEYSTORE_LOCATION`, `SSL_KEYSTORE_PASSWORD` и т. д.
Если keystore не задан, используется `certs/clients/<сервис>.p12`.

## Порты и веб-интерфейсы

| Сервис | Адрес |
|---|---|
| Kafka, основной кластер (SSL) | `localhost:19093`, `localhost:29093`, `localhost:39093` |
| Kafka, второй кластер (SSL) | `localhost:19193`, `localhost:29193`, `localhost:39193` |
| Kafka Connect REST | http://localhost:8083 |
| HDFS NameNode UI | http://localhost:9870 |
| Spark Master UI | http://localhost:8090 |
| Prometheus | http://localhost:9090 |
| Alertmanager | http://localhost:9093 |
| Grafana | http://localhost:3030 (`admin` / `admin`) |

