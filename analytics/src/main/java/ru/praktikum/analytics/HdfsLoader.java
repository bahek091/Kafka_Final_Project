package ru.praktikum.analytics;

import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.kafka.KafkaClients;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Consumer аналитической системы: читает данные из второго кластера Kafka и складывает их в HDFS.
 * <p>
 * Записи копятся в памяти и сбрасываются отдельным файлом на каждый топик — по объёму
 * ({@code LOADER_BATCH_SIZE}) или по времени ({@code LOADER_FLUSH_SECONDS}). Offset'ы коммитятся
 * только после успешной записи файла в HDFS (at-least-once: при сбое данные не теряются).
 */
public final class HdfsLoader {

    private static final Logger log = LoggerFactory.getLogger(HdfsLoader.class);

    static final String CLIENT_NAME = "analytics";
    static final String GROUP_ID = "analytics-hdfs-loader";
    static final List<String> TOPICS = List.of(Topics.PRODUCTS_FILTERED, Topics.CLIENT_REQUESTS);

    private final FileSystem fs;
    private final KafkaConsumer<String, String> consumer;
    private final int batchSize;
    private final Duration flushInterval;
    private final Map<String, List<String>> buffer = new LinkedHashMap<>();
    private int buffered;
    private Instant lastFlush = Instant.now();

    HdfsLoader(FileSystem fs, KafkaSettings settings, int batchSize, Duration flushInterval) {
        this.fs = fs;
        this.batchSize = batchSize;
        this.flushInterval = flushInterval;
        Properties props = KafkaClients.consumerProperties(settings, GROUP_ID);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, batchSize);
        this.consumer = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
    }

    public static void run() throws IOException {
        int batchSize = Integer.parseInt(System.getenv().getOrDefault("LOADER_BATCH_SIZE", "500"));
        int flushSeconds = Integer.parseInt(System.getenv().getOrDefault("LOADER_FLUSH_SECONDS", "15"));

        FileSystem fs = Hdfs.connect();
        HdfsLoader loader = new HdfsLoader(fs,
                KafkaSettings.forClient(CLIENT_NAME, KafkaSettings.MIRROR_PREFIX),
                batchSize, Duration.ofSeconds(flushSeconds));

        Thread main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            loader.consumer.wakeup();
            try {
                main.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }, "shutdown"));

        log.info("Загрузка {} -> {}{}/<topic> (партия {} записей или {} с)",
                TOPICS, fs.getUri(), Hdfs.RAW_DIR, batchSize, flushSeconds);
        loader.loop();
    }

    void loop() {
        consumer.subscribe(TOPICS, new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                // Перед потерей партиций сохраняем накопленное, чтобы не было дублей у нового владельца
                flushAndCommit();
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                log.info("Назначены партиции: {}", partitions);
            }
        });
        try {
            while (true) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    if (r.value() != null) {
                        buffer.computeIfAbsent(r.topic(), t -> new ArrayList<>()).add(r.value());
                        buffered++;
                    }
                }
                boolean timeUp = Duration.between(lastFlush, Instant.now()).compareTo(flushInterval) >= 0;
                if (buffered >= batchSize || (timeUp && buffered > 0)) {
                    flushAndCommit();
                }
            }
        } catch (WakeupException e) {
            log.info("Остановка: сохраняю накопленные записи");
            flushAndCommit();
        } finally {
            consumer.close();
        }
    }

    private void flushAndCommit() {
        if (buffered == 0) {
            return;
        }
        Instant now = Instant.now();
        buffer.forEach((topic, lines) -> {
            if (!lines.isEmpty()) {
                write(Hdfs.rawFile(topic, now), lines);
            }
        });
        consumer.commitSync();
        buffer.clear();
        buffered = 0;
        lastFlush = now;
    }

    /**
     * Запись через временный файл и атомарный rename: читатели (Spark) никогда не видят
     * недописанный файл, а при сбое не остаётся пустых файлов. Spark игнорирует файлы,
     * начинающиеся с «_».
     */
    private void write(Path path, List<String> lines) {
        Path tmp = new Path(path.getParent(), "_" + path.getName() + ".tmp");
        try {
            try (FSDataOutputStream out = fs.create(tmp, true)) {
                for (String line : lines) {
                    out.write(line.getBytes(StandardCharsets.UTF_8));
                    out.write('\n');
                }
                out.hsync();
            }
            if (!fs.rename(tmp, path)) {
                throw new IOException("rename " + tmp + " -> " + path + " не выполнен");
            }
        } catch (IOException e) {
            try {
                fs.delete(tmp, false);
            } catch (IOException ignored) {
                // HDFS недоступен — временный файл останется, но Spark его не читает
            }
            throw new UncheckedIOException("Не удалось записать " + path, e);
        }
        log.info("Записано в HDFS: {} ({} записей)", path, lines.size());
    }
}
