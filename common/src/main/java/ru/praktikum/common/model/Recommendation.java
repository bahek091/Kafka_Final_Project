package ru.praktikum.common.model;

import java.time.Instant;
import java.util.List;

/**
 * Персональные рекомендации, которые аналитическая система пишет в отдельный топик.
 */
public record Recommendation(
        String userId,
        List<Item> items,
        Instant generatedAt
) {

    public record Item(String productId, String name, String category, double score) {
    }
}
