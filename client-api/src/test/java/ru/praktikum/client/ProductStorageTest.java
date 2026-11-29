package ru.praktikum.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.praktikum.common.model.Product;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProductStorageTest {

    @Test
    void searchIsCaseInsensitiveAndUsesLatestVersion(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("products.jsonl");
        Files.write(file, List.of(
                "{\"product_id\":\"1\",\"name\":\"Умные часы XYZ\",\"price\":{\"amount\":100,\"currency\":\"RUB\"}}",
                "{\"product_id\":\"2\",\"name\":\"Наушники\"}",
                "не JSON — строка пропускается",
                "",
                "{\"product_id\":\"1\",\"name\":\"Умные часы XYZ\",\"price\":{\"amount\":90,\"currency\":\"RUB\"}}"
        ), StandardCharsets.UTF_8);

        ProductStorage storage = ProductStorage.load(file);
        List<Product> found = storage.searchByName("ЧАСЫ");

        assertEquals(2, storage.all().size());
        assertEquals(1, found.size());
        assertEquals(90, found.get(0).price().amount());
    }

    @Test
    void missingFileMeansEmptyStorage(@TempDir Path dir) {
        assertTrue(ProductStorage.load(dir.resolve("absent.jsonl")).searchByName("x").isEmpty());
    }
}
