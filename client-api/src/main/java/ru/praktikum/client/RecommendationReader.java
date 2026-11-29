package ru.praktikum.client;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import ru.praktikum.common.json.JsonDeserializer;
import ru.praktikum.common.kafka.KafkaSettings;
import ru.praktikum.common.kafka.Topics;
import ru.praktikum.common.model.Recommendation;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Чтение рекомендаций из compacted-топика {@value Topics#RECOMMENDATIONS} второго кластера.
 * Ключ = user_id, актуальна последняя запись для ключа.
 */
public final class RecommendationReader {

    private final KafkaSettings settings;

    public RecommendationReader(KafkaSettings settings) {
        this.settings = settings;
    }

    public Optional<Recommendation> forUser(String userId) {
        Recommendation found = null;
        try (KafkaConsumer<String, Recommendation> consumer = new KafkaConsumer<>(
                settings.toProperties(), new StringDeserializer(), new JsonDeserializer<>(Recommendation.class))) {

            List<TopicPartition> partitions = consumer.partitionsFor(Topics.RECOMMENDATIONS).stream()
                    .map(PartitionInfo::partition)
                    .map(p -> new TopicPartition(Topics.RECOMMENDATIONS, p))
                    .toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);

            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
                for (ConsumerRecord<String, Recommendation> r : consumer.poll(Duration.ofMillis(500))) {
                    if (userId.equals(r.key())) {
                        found = r.value(); // null = tombstone, рекомендации удалены
                    }
                }
            }
        }
        return Optional.ofNullable(found);
    }
}
