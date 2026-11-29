package ru.praktikum.common.model;

import java.time.Instant;

/**
 * Запись в списке запрещённых товаров (топик banned-products, ключ = product_id).
 * Снятие запрета — tombstone (null-значение) с тем же ключом.
 */
public record BannedProduct(
        String productId,
        String reason,
        Instant bannedAt
) {
}
