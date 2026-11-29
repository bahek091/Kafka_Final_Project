package ru.praktikum.streams;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.json.JsonSerde;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.BannedProduct;
import ru.praktikum.common.model.Product;

/**
 * Топология потоковой проверки товаров:
 * <pre>
 *   shop-products ──► валидация ──► leftJoin(banned-products как GlobalKTable) ──► только не найденные ──► products-filtered
 * </pre>
 * GlobalKTable целиком реплицируется на каждый экземпляр приложения, поэтому join не требует
 * совпадения партиций и перераспределения данных, а изменения списка применяются сразу.
 */
public final class BannedFilterTopology {

    private static final Logger log = LoggerFactory.getLogger(BannedFilterTopology.class);

    public static final String BANNED_STORE = "banned-products-store";

    private BannedFilterTopology() {
    }

    /** Результат join'а: товар и запись о запрете (или null). */
    record Checked(Product product, BannedProduct banned) {
    }

    public static Topology build() {
        Serde<String> keys = Serdes.String();
        Serde<Product> products = JsonSerde.of(Product.class);
        Serde<BannedProduct> bannedSerde = JsonSerde.of(BannedProduct.class);

        StreamsBuilder builder = new StreamsBuilder();

        GlobalKTable<String, BannedProduct> banned = builder.globalTable(
                Topics.BANNED_PRODUCTS,
                Consumed.with(keys, bannedSerde),
                Materialized.as(BANNED_STORE));

        KStream<String, Product> source = builder.stream(
                Topics.SHOP_PRODUCTS, Consumed.with(keys, products).withName("shop-products-source"));

        source
                .filter((key, product) -> {
                    boolean valid = product != null && product.productId() != null && !product.productId().isBlank();
                    if (!valid) {
                        log.warn("Пропущена некорректная запись: key={}, value={}", key, product);
                    }
                    return valid;
                }, Named.as("validate"))
                .leftJoin(banned,
                        (key, product) -> product.productId(),
                        Checked::new,
                        Named.as("check-banned"))
                .filter((key, checked) -> {
                    if (checked.banned() != null) {
                        log.info("ЗАБЛОКИРОВАН {} «{}» ({}): {}", checked.product().productId(),
                                checked.product().name(), checked.product().storeId(), checked.banned().reason());
                        return false;
                    }
                    log.info("Пропущен {} «{}»", checked.product().productId(), checked.product().name());
                    return true;
                }, Named.as("drop-banned"))
                .mapValues(Checked::product, Named.as("unwrap"))
                .to(Topics.PRODUCTS_FILTERED, Produced.with(keys, products).withName("products-filtered-sink"));

        return builder.build();
    }
}
