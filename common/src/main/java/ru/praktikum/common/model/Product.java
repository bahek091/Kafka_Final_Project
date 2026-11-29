package ru.praktikum.common.model;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Товар, который магазин отправляет через SHOP API.
 * Поля в JSON именуются в snake_case (см. {@link ru.praktikum.common.json.Json}).
 */
public record Product(
        String productId,
        String name,
        String description,
        Price price,
        String category,
        String brand,
        Stock stock,
        String sku,
        List<String> tags,
        List<Image> images,
        Map<String, String> specifications,
        Instant createdAt,
        Instant updatedAt,
        String index,
        String storeId
) {

    public record Price(double amount, String currency) {
    }

    public record Stock(int available, int reserved) {
    }

    public record Image(String url, String alt) {
    }
}
