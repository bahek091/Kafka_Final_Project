package ru.praktikum.client;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.json.Json;
import ru.praktikum.common.model.Product;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Доступ к хранилищу товаров — файлу, который Kafka Connect пишет из топика products-filtered
 * (одна JSON-запись на строку). Файл только дописывается, поэтому для каждого product_id
 * берётся последняя версия.
 */
public final class ProductStorage {

    private static final Logger log = LoggerFactory.getLogger(ProductStorage.class);

    private final Map<String, Product> products;

    private ProductStorage(Map<String, Product> products) {
        this.products = products;
    }

    public static ProductStorage load(Path file) {
        Map<String, Product> latest = new LinkedHashMap<>();
        if (!Files.exists(file)) {
            log.warn("Хранилище {} не найдено — товаров пока нет", file);
            return new ProductStorage(latest);
        }
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String line;
            int lineNo = 0;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                if (line.isBlank()) {
                    continue;
                }
                try {
                    Product p = Json.fromString(line, Product.class);
                    if (p.productId() != null) {
                        latest.remove(p.productId()); // чтобы порядок отражал последнее обновление
                        latest.put(p.productId(), p);
                    }
                } catch (UncheckedIOException e) {
                    log.warn("Строка {} хранилища пропущена: не JSON товара", lineNo);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Не удалось прочитать " + file, e);
        }
        return new ProductStorage(latest);
    }

    /** Поиск по вхождению подстроки в название, без учёта регистра. */
    public List<Product> searchByName(String query) {
        String q = query.toLowerCase(Locale.ROOT).trim();
        return products.values().stream()
                .filter(p -> p.name() != null && p.name().toLowerCase(Locale.ROOT).contains(q))
                .sorted(Comparator.comparing(Product::name))
                .toList();
    }

    public Collection<Product> all() {
        return products.values();
    }
}
