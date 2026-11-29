package ru.praktikum.shop;

import org.junit.jupiter.api.Test;
import ru.praktikum.common.model.Product;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProductFileReaderTest {

    @Test
    void readsRepositoryDataFile() throws Exception {
        // Тесты запускаются из каталога модуля, файл данных — в корне проекта
        List<Product> products = ProductFileReader.read(Path.of("../data/products.json"));

        assertEquals(20, products.size());
        assertTrue(products.stream().allMatch(p -> p.price() != null && p.price().amount() > 0));
        assertEquals("Умные часы XYZ", products.get(0).name());
    }

    @Test
    void rejectsDuplicateIds() {
        String json = """
                [{"product_id":"1","store_id":"s"},{"product_id":"1","store_id":"s"}]""";
        assertThrows(IllegalArgumentException.class, () -> ProductFileReader.read(stream(json)));
    }

    @Test
    void rejectsMissingProductId() {
        String json = """
                [{"name":"без id","store_id":"s"}]""";
        assertThrows(IllegalArgumentException.class, () -> ProductFileReader.read(stream(json)));
    }

    private static ByteArrayInputStream stream(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }
}
