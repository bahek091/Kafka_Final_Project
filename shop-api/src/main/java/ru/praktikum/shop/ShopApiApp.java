package ru.praktikum.shop;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.json.JsonSerializer;
import ru.praktikum.common.kafka.KafkaClients;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.Product;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * Эмулятор SHOP API: читает товары из файла и отправляет их в топик {@value Topics#SHOP_PRODUCTS}.
 * <pre>
 *   java -jar shop-api.jar [файл] [--delay-ms N]
 * </pre>
 * Ключ сообщения — product_id: все версии товара попадают в одну партицию и обрабатываются по порядку.
 */
public final class ShopApiApp {

    private static final Logger log = LoggerFactory.getLogger(ShopApiApp.class);
    private static final String CLIENT_NAME = "shop-api";

    public static void main(String[] args) throws Exception {
        Path file = Path.of("data/products.json");
        long delayMs = 0;
        for (int i = 0; i < args.length; i++) {
            if ("--delay-ms".equals(args[i]) && i + 1 < args.length) {
                delayMs = Long.parseLong(args[++i]);
            } else {
                file = Path.of(args[i]);
            }
        }

        List<Product> products = ProductFileReader.read(file);
        log.info("Прочитано товаров из {}: {}", file, products.size());

        KafkaSettings settings = KafkaSettings.forClient(CLIENT_NAME);
        int failed = 0;
        try (KafkaProducer<String, Product> producer = KafkaClients.producer(
                settings, CLIENT_NAME, new StringSerializer(), new JsonSerializer<>())) {

            List<Future<RecordMetadata>> results = new ArrayList<>();
            for (Product p : products) {
                results.add(producer.send(new ProducerRecord<>(Topics.SHOP_PRODUCTS, p.productId(), p)));
                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }
            producer.flush();

            for (int i = 0; i < results.size(); i++) {
                Product p = products.get(i);
                try {
                    RecordMetadata md = results.get(i).get();
                    log.info("Отправлен {} «{}» ({}) -> {}-{}@{}",
                            p.productId(), p.name(), p.storeId(), md.topic(), md.partition(), md.offset());
                } catch (ExecutionException e) {
                    failed++;
                    log.error("Не удалось отправить {}: {}", p.productId(), e.getCause().toString());
                }
            }
        }

        log.info("Готово: отправлено {}, ошибок {}", products.size() - failed, failed);
        if (failed > 0) {
            System.exit(1);
        }
    }
}
