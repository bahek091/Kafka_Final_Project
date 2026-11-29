package ru.praktikum.common.model;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Запрос клиента через CLIENT API. Отправляется в Kafka для аналитики
 * и в систему хранения.
 *
 * @param productIds товары, показанные клиенту в ответ на запрос (для аналитики интересов)
 */
public record ClientEvent(
        String eventId,
        String userId,
        Type type,
        String query,
        List<String> productIds,
        Instant timestamp
) {

    public enum Type {
        /** Поиск товара по имени. */
        SEARCH,
        /** Запрос персонализированных рекомендаций. */
        RECOMMEND
    }

    public static ClientEvent of(String userId, Type type, String query, List<String> productIds) {
        return new ClientEvent(UUID.randomUUID().toString(), userId, type, query, productIds, Instant.now());
    }
}
