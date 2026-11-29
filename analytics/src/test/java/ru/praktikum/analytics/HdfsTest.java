package ru.praktikum.analytics;

import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Test;
import ru.praktikum.common.json.Json;
import ru.praktikum.common.model.Recommendation;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HdfsTest {

    @Test
    void rawFileIsPartitionedByUtcDate() {
        Path p = Hdfs.rawFile("client-requests", Instant.parse("2026-11-29T23:59:59Z"));

        assertEquals("/data/raw/client-requests/dt=2026-11-29", p.getParent().toString());
        assertTrue(p.getName().startsWith("part-") && p.getName().endsWith(".jsonl"));
    }

    @Test
    void parsesSparkRecommendationOutput() {
        // Формат строки, которую пишет Spark (лишнее поле rank игнорируется)
        String line = """
                {"user_id":"user_001","items":[{"rank":1,"product_id":"12346","name":"Наушники",\
                "category":"Электроника","score":1.0}],"generated_at":"2026-11-29T20:00:00Z"}""";

        Recommendation r = Json.fromString(line, Recommendation.class);

        assertEquals("user_001", r.userId());
        assertEquals("12346", r.items().get(0).productId());
        assertEquals(Instant.parse("2026-11-29T20:00:00Z"), r.generatedAt());
    }
}
