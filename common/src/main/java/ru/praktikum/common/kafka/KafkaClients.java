package ru.praktikum.common.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Properties;

/**
 * Фабрика клиентов Kafka с едиными надёжными настройками.
 */
public final class KafkaClients {

    private KafkaClients() {
    }

    /**
     * Свойства продюсера: {@code acks=all} + идемпотентность — вместе с
     * {@code min.insync.replicas=2} на топиках это гарантирует, что запись
     * подтверждена минимум двумя репликами.
     */
    public static Properties producerProperties(KafkaSettings settings, String clientId) {
        Properties props = settings.toProperties();
        props.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        return props;
    }

    public static Properties consumerProperties(KafkaSettings settings, String groupId) {
        Properties props = settings.toProperties();
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    public static <K, V> KafkaProducer<K, V> producer(KafkaSettings settings, String clientId,
                                                      Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        return new KafkaProducer<>(producerProperties(settings, clientId), keySerializer, valueSerializer);
    }

    public static <K, V> KafkaConsumer<K, V> consumer(KafkaSettings settings, String groupId,
                                                      Deserializer<K> keyDeserializer, Deserializer<V> valueDeserializer) {
        return new KafkaConsumer<>(consumerProperties(settings, groupId), keyDeserializer, valueDeserializer);
    }

    public static Admin admin(KafkaSettings settings) {
        return Admin.create(settings.toProperties());
    }
}
