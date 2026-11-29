package ru.praktikum.analytics.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecommendationJobTest {

    private static SparkSession spark;

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master("local[1]").appName("test")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "1")
                .config("spark.sql.session.timeZone", "UTC")
                .getOrCreate();
    }

    @AfterAll
    static void stop() {
        spark.stop();
    }

    private static final List<String> PRODUCTS = List.of(
            p("1", "Часы", "Электроника", 5000, "2023-10-01T00:00:00Z"),
            p("1", "Часы", "Электроника", 4500, "2023-10-10T00:00:00Z"), // новая версия
            p("2", "Наушники", "Электроника", 8000, "2023-10-01T00:00:00Z"),
            p("3", "Смартфон", "Электроника", 30000, "2023-10-01T00:00:00Z"),
            p("4", "Книга", "Книги", 900, "2023-10-01T00:00:00Z"),
            p("5", "Коврик", "Спорт", 1900, "2023-10-01T00:00:00Z"));

    private static final List<String> EVENTS = List.of(
            e("alice", "SEARCH", "[\"1\"]"),
            e("alice", "SEARCH", "[\"1\"]"),
            e("bob", "SEARCH", "[\"4\"]"),
            e("bob", "SEARCH", "[\"2\"]"),
            e("carol", "RECOMMEND", "[]"),            // новый пользователь, без поиска
            "{\"user_id\":\"dave\",\"type\":\"SEARCH\"}"); // без product_ids

    @Test
    void computesRecommendations() {
        RecommendationJob.Result r = RecommendationJob.compute(json(PRODUCTS), json(EVENTS), 3);
        Map<String, List<String>> recs = r.recommendations().collectAsList().stream()
                .collect(Collectors.toMap(row -> row.getString(row.fieldIndex("user_id")),
                        row -> row.<Row>getList(row.fieldIndex("items")).stream()
                                .map(i -> i.getString(i.fieldIndex("product_id"))).toList()));

        // alice смотрела часы (1) — рекомендуются другие товары электроники, просмотренное исключено
        assertEquals(3, recs.get("alice").size());
        assertFalse(recs.get("alice").contains("1"));
        assertTrue(recs.get("alice").subList(0, 2).containsAll(List.of("2", "3")));

        // bob смотрел книгу и наушники — первым идёт товар из интересной категории
        assertFalse(recs.get("bob").contains("4"));
        assertFalse(recs.get("bob").contains("2"));
        assertTrue(List.of("1", "3").contains(recs.get("bob").get(0)));

        // carol без истории получает популярные товары
        assertEquals(3, recs.get("carol").size());
        assertTrue(recs.get("carol").contains("1"));
    }

    @Test
    void computesReports() {
        RecommendationJob.Result r = RecommendationJob.compute(json(PRODUCTS), json(EVENTS), 5);

        Row top = r.topProducts().first();
        assertEquals("1", top.getString(top.fieldIndex("product_id")));
        assertEquals(2L, top.getLong(top.fieldIndex("views")));
        assertEquals(4500.0, top.getDouble(top.fieldIndex("price")), 0.001); // последняя версия товара

        Row electronics = r.categoryStats().first();
        assertEquals("Электроника", electronics.getString(electronics.fieldIndex("category")));
        assertEquals(3L, electronics.getLong(electronics.fieldIndex("products")));
        assertEquals(3L, electronics.getLong(electronics.fieldIndex("views")));
    }

    private static Dataset<Row> json(List<String> lines) {
        return spark.read().json(spark.createDataset(lines, Encoders.STRING()));
    }

    private static String p(String id, String name, String category, double price, String updated) {
        return String.format(java.util.Locale.ROOT,
                "{\"product_id\":\"%s\",\"name\":\"%s\",\"category\":\"%s\",\"price\":{\"amount\":%.2f,\"currency\":\"RUB\"},"
                        + "\"updated_at\":\"%s\",\"store_id\":\"s1\"}", id, name, category, price, updated);
    }

    private static String e(String user, String type, String productIds) {
        return String.format("{\"user_id\":\"%s\",\"type\":\"%s\",\"product_ids\":%s,\"timestamp\":\"2026-11-29T10:00:00Z\"}",
                user, type, productIds);
    }
}
