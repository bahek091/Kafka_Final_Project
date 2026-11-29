package ru.praktikum.analytics;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.praktikum.common.json.Json;
import ru.praktikum.common.json.JsonSerializer;
import ru.praktikum.common.kafka.KafkaClients;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.Recommendation;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Producer аналитической системы: читает рекомендации, рассчитанные Spark, из HDFS
 * и публикует их в топик {@value Topics#RECOMMENDATIONS} второго кластера (ключ = user_id).
 */
public final class RecommendationPublisher {

    private static final Logger log = LoggerFactory.getLogger(RecommendationPublisher.class);

    private RecommendationPublisher() {
    }

    public static int run() throws Exception {
        List<Recommendation> recommendations;
        try (FileSystem fs = Hdfs.connect()) {
            recommendations = read(fs, new Path(Hdfs.RECOMMENDATIONS_DIR));
        }
        if (recommendations.isEmpty()) {
            log.warn("В {} нет рекомендаций — нечего публиковать", Hdfs.RECOMMENDATIONS_DIR);
            return 0;
        }

        KafkaSettings settings = KafkaSettings.forClient(HdfsLoader.CLIENT_NAME, KafkaSettings.MIRROR_PREFIX);
        try (KafkaProducer<String, Recommendation> producer = KafkaClients.producer(
                settings, "analytics-publisher", new StringSerializer(), new JsonSerializer<>())) {
            for (Recommendation r : recommendations) {
                producer.send(new ProducerRecord<>(Topics.RECOMMENDATIONS, r.userId(), r)).get();
                log.info("Рекомендации для {}: {}", r.userId(),
                        r.items().stream().map(Recommendation.Item::productId).toList());
            }
        }
        log.info("Опубликовано рекомендаций: {} -> {}", recommendations.size(), Topics.RECOMMENDATIONS);
        return recommendations.size();
    }

    static List<Recommendation> read(FileSystem fs, Path dir) throws IOException {
        List<Recommendation> result = new ArrayList<>();
        if (!fs.exists(dir)) {
            return result;
        }
        for (FileStatus file : fs.listStatus(dir, p -> p.getName().startsWith("part-"))) {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(fs.open(file.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.isBlank()) {
                        result.add(Json.fromString(line, Recommendation.class));
                    }
                }
            }
        }
        return result;
    }
}
