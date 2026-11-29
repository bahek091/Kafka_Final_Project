package ru.praktikum.common;

import org.junit.jupiter.api.Test;
import ru.praktikum.common.json.Json;
import ru.praktikum.common.model.Product;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonTest {

    private static final String SAMPLE = """
            {
              "product_id": "12345",
              "name": "Умные часы XYZ",
              "description": "Умные часы с функцией мониторинга здоровья, GPS и уведомлениями.",
              "price": {"amount": 4999.99, "currency": "RUB"},
              "category": "Электроника",
              "brand": "XYZ",
              "stock": {"available": 150, "reserved": 20},
              "sku": "XYZ-12345",
              "tags": ["умные часы", "гаджеты", "технологии"],
              "images": [
                {"url": "https://example.com/images/product1.jpg", "alt": "Умные часы XYZ - вид спереди"},
                {"url": "https://example.com/images/product1_side.jpg", "alt": "Умные часы XYZ - вид сбоку"}
              ],
              "specifications": {
                "weight": "50g",
                "dimensions": "42mm x 36mm x 10mm",
                "battery_life": "24 hours",
                "water_resistance": "IP68"
              },
              "created_at": "2023-10-01T12:00:00Z",
              "updated_at": "2023-10-10T15:30:00Z",
              "index": "products",
              "store_id": "store_001"
            }
            """;

    @Test
    void parsesProductFromTaskSample() {
        Product p = Json.fromString(SAMPLE, Product.class);

        assertEquals("12345", p.productId());
        assertEquals(4999.99, p.price().amount());
        assertEquals(150, p.stock().available());
        assertEquals(2, p.images().size());
        assertEquals("24 hours", p.specifications().get("battery_life"));
        assertEquals(Instant.parse("2023-10-01T12:00:00Z"), p.createdAt());
        assertEquals("store_001", p.storeId());
    }

    @Test
    void roundTripKeepsSnakeCase() {
        Product p = Json.fromString(SAMPLE, Product.class);
        String json = Json.toString(p);

        assertTrue(json.contains("\"product_id\":\"12345\""));
        assertTrue(json.contains("\"created_at\":\"2023-10-01T12:00:00Z\""));
        assertEquals(p, Json.fromString(json, Product.class));
    }
}
