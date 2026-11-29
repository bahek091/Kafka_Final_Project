package ru.praktikum.streams;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.praktikum.common.json.JsonDeserializer;
import ru.praktikum.common.json.JsonSerializer;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.BannedProduct;
import ru.praktikum.common.model.Product;

import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BannedFilterTopologyTest {

    private TopologyTestDriver driver;
    private TestInputTopic<String, Product> products;
    private TestInputTopic<String, BannedProduct> banned;
    private TestInputTopic<String, String> rawProducts;
    private TestOutputTopic<String, Product> filtered;

    @BeforeEach
    void setUp() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                org.apache.kafka.streams.errors.LogAndContinueExceptionHandler.class);
        driver = new TopologyTestDriver(BannedFilterTopology.build(), props);

        products = driver.createInputTopic(Topics.SHOP_PRODUCTS, new StringSerializer(), new JsonSerializer<>());
        rawProducts = driver.createInputTopic(Topics.SHOP_PRODUCTS, new StringSerializer(), new StringSerializer());
        banned = driver.createInputTopic(Topics.BANNED_PRODUCTS, new StringSerializer(), new JsonSerializer<>());
        filtered = driver.createOutputTopic(Topics.PRODUCTS_FILTERED,
                new StringDeserializer(), new JsonDeserializer<>(Product.class));
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void passesAllowedProduct() {
        products.pipeInput("1", product("1", "Часы"));

        List<Product> out = filtered.readValuesToList();
        assertEquals(1, out.size());
        assertEquals("Часы", out.get(0).name());
    }

    @Test
    void dropsBannedProduct() {
        banned.pipeInput("99", new BannedProduct("99", "оружие", Instant.now()));

        products.pipeInput("1", product("1", "Часы"));
        products.pipeInput("99", product("99", "Пистолет"));

        List<Product> out = filtered.readValuesToList();
        assertEquals(List.of("1"), out.stream().map(Product::productId).toList());
    }

    @Test
    void unbanWithTombstoneLetsProductThrough() {
        banned.pipeInput("99", new BannedProduct("99", "оружие", Instant.now()));
        products.pipeInput("99", product("99", "Пистолет"));
        assertTrue(filtered.isEmpty());

        banned.pipeInput("99", (BannedProduct) null);
        products.pipeInput("99", product("99", "Пистолет"));

        assertEquals(1, filtered.readValuesToList().size());
    }

    @Test
    void joinsByProductIdNotByMessageKey() {
        banned.pipeInput("99", new BannedProduct("99", "оружие", Instant.now()));

        // Магазин отправил товар с другим ключом — проверка всё равно по product_id
        products.pipeInput("other-key", product("99", "Пистолет"));

        assertTrue(filtered.isEmpty());
    }

    @Test
    void skipsInvalidRecordsWithoutStopping() {
        rawProducts.pipeInput("bad", "это не JSON");
        rawProducts.pipeInput("no-id", "{\"name\":\"без id\"}");
        products.pipeInput("1", product("1", "Часы"));

        assertEquals(1, filtered.readValuesToList().size());
    }

    private static Product product(String id, String name) {
        return new Product(id, name, null, new Product.Price(100, "RUB"), "Тест", null, null,
                null, null, null, null, null, null, "products", "store_001");
    }
}
