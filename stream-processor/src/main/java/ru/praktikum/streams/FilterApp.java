package ru.praktikum.streams;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.kafka.KafkaSettings;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис потоковой фильтрации запрещённых товаров (Kafka Streams).
 */
public final class FilterApp {

    private static final Logger log = LoggerFactory.getLogger(FilterApp.class);

    /** application.id — он же префикс group.id, transactional.id и внутренних топиков (под него выданы ACL). */
    public static final String APPLICATION_ID = "banned-filter";
    private static final String CLIENT_NAME = "stream-processor";

    private FilterApp() {
    }

    static Properties streamsProperties(KafkaSettings settings) {
        Properties props = settings.toProperties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        // exactly-once: чтение, запись и коммит offset'ов выполняются в одной транзакции
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.producerPrefix(ProducerConfig.ACKS_CONFIG), "all");
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                System.getenv().getOrDefault("STREAMS_STATE_DIR", System.getProperty("java.io.tmpdir") + "/kafka-streams"));
        // Битый JSON не должен останавливать обработку: пишем в лог и идём дальше
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class);
        return props;
    }

    public static void run() throws InterruptedException {
        KafkaStreams streams = new KafkaStreams(
                BannedFilterTopology.build(), streamsProperties(KafkaSettings.forClient(CLIENT_NAME)));

        CountDownLatch done = new CountDownLatch(1);
        streams.setStateListener((newState, oldState) -> {
            log.info("Состояние Kafka Streams: {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.ERROR || newState == KafkaStreams.State.NOT_RUNNING) {
                done.countDown();
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            done.countDown();
        }, "shutdown"));

        log.info("Топология:\n{}", BannedFilterTopology.build().describe());
        streams.start();
        done.await();

        if (streams.state() == KafkaStreams.State.ERROR) {
            System.exit(1);
        }
    }
}
