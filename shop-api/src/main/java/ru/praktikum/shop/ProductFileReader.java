package ru.praktikum.shop;

import com.fasterxml.jackson.core.type.TypeReference;
import ru.praktikum.common.json.Json;
import ru.praktikum.common.model.Product;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Читает файл с товарами магазинов: JSON-массив объектов в формате SHOP API.
 */
public final class ProductFileReader {

    private ProductFileReader() {
    }

    public static List<Product> read(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            return read(in);
        }
    }

    public static List<Product> read(InputStream in) throws IOException {
        List<Product> products = Json.MAPPER.readValue(in, new TypeReference<>() {
        });
        validate(products);
        return products;
    }

    private static void validate(List<Product> products) {
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < products.size(); i++) {
            Product p = products.get(i);
            if (p == null) {
                throw new IllegalArgumentException("Пустой элемент #" + i);
            }
            if (p.productId() == null || p.productId().isBlank()) {
                throw new IllegalArgumentException("У товара #" + i + " не задан product_id");
            }
            if (p.storeId() == null || p.storeId().isBlank()) {
                throw new IllegalArgumentException("У товара " + p.productId() + " не задан store_id");
            }
            if (!ids.add(p.productId())) {
                throw new IllegalArgumentException("Повторяющийся product_id: " + p.productId());
            }
        }
    }
}
