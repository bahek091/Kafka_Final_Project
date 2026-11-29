package ru.praktikum.common.kafka;

/** Имена топиков платформы. */
public final class Topics {

    /** Сырые данные о товарах от магазинов (SHOP API). */
    public static final String SHOP_PRODUCTS = "shop-products";
    /** Товары, прошедшие проверку на запрещённые. */
    public static final String PRODUCTS_FILTERED = "products-filtered";
    /** Список запрещённых товаров (compacted). */
    public static final String BANNED_PRODUCTS = "banned-products";
    /** Запросы клиентов (CLIENT API). */
    public static final String CLIENT_REQUESTS = "client-requests";
    /** Персональные рекомендации от аналитической системы. */
    public static final String RECOMMENDATIONS = "recommendations";

    private Topics() {
    }
}
