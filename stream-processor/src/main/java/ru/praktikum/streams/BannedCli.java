package ru.praktikum.streams;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import ru.praktikum.common.json.JsonDeserializer;
import ru.praktikum.common.json.JsonSerializer;
import ru.praktikum.common.kafka.KafkaClients;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.BannedProduct;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Управление списком запрещённых товаров:
 * <pre>
 *   banned add &lt;product_id&gt; [причина...]   — запретить товар
 *   banned remove &lt;product_id&gt;             — снять запрет (tombstone)
 *   banned list                           — показать текущий список
 * </pre>
 * Список хранится в compacted-топике {@value Topics#BANNED_PRODUCTS}; фильтр подхватывает изменения сразу.
 */
public final class BannedCli {

    private static final String CLIENT_NAME = "banned-cli";

    private final KafkaSettings settings;

    BannedCli(KafkaSettings settings) {
        this.settings = settings;
    }

    public static int run(String[] args) throws Exception {
        BannedCli cli = new BannedCli(KafkaSettings.forClient(CLIENT_NAME));
        String command = args.length > 0 ? args[0] : "help";
        switch (command) {
            case "add" -> {
                if (args.length < 2) {
                    return usage();
                }
                String reason = args.length > 2
                        ? String.join(" ", Arrays.copyOfRange(args, 2, args.length))
                        : "Запрещён к продаже";
                cli.add(args[1], reason);
            }
            case "remove" -> {
                if (args.length < 2) {
                    return usage();
                }
                cli.remove(args[1]);
            }
            case "list" -> cli.list();
            default -> {
                return usage();
            }
        }
        return 0;
    }

    private static int usage() {
        System.out.println("""
                Использование:
                  banned add <product_id> [причина...]   запретить товар
                  banned remove <product_id>             снять запрет
                  banned list                            показать список запрещённых""");
        return 2;
    }

    void add(String productId, String reason) throws Exception {
        BannedProduct value = new BannedProduct(productId, reason, Instant.now());
        RecordMetadata md = send(productId, value);
        System.out.printf("Товар %s добавлен в список запрещённых (%s) [offset %d]%n", productId, reason, md.offset());
    }

    void remove(String productId) throws Exception {
        RecordMetadata md = send(productId, null);
        System.out.printf("Товар %s удалён из списка запрещённых [offset %d]%n", productId, md.offset());
    }

    void list() {
        Map<String, BannedProduct> current = readAll();
        if (current.isEmpty()) {
            System.out.println("Список запрещённых товаров пуст");
            return;
        }
        System.out.printf("Запрещённые товары (%d):%n", current.size());
        current.values().forEach(b ->
                System.out.printf("  %-10s %-25s %s%n", b.productId(), b.bannedAt(), b.reason()));
    }

    private RecordMetadata send(String productId, BannedProduct value) throws Exception {
        try (KafkaProducer<String, BannedProduct> producer = KafkaClients.producer(
                settings, CLIENT_NAME, new StringSerializer(), new JsonSerializer<>())) {
            return producer.send(new ProducerRecord<>(Topics.BANNED_PRODUCTS, productId, value)).get();
        }
    }

    /** Читает топик от начала до текущего конца и сворачивает его в актуальное состояние. */
    private Map<String, BannedProduct> readAll() {
        Map<String, BannedProduct> state = new TreeMap<>();
        // Без group.id: читаем весь топик через assign, offset'ы не коммитим
        try (KafkaConsumer<String, BannedProduct> consumer = new KafkaConsumer<>(
                settings.toProperties(), new StringDeserializer(), new JsonDeserializer<>(BannedProduct.class))) {

            List<TopicPartition> partitions = consumer.partitionsFor(Topics.BANNED_PRODUCTS).stream()
                    .map(PartitionInfo::partition)
                    .map(p -> new TopicPartition(Topics.BANNED_PRODUCTS, p))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, BannedProduct> r : consumer.poll(Duration.ofMillis(500))) {
                    if (r.value() == null) {
                        state.remove(r.key());
                    } else {
                        state.put(r.key(), r.value());
                    }
                }
            }
        }
        return state;
    }
}
