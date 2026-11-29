package ru.praktikum.common.json;

import org.apache.kafka.common.serialization.Deserializer;

/** Kafka-десериализатор JSON в объект заданного типа. Tombstone (null) возвращается как null. */
public class JsonDeserializer<T> implements Deserializer<T> {

    private final Class<T> type;

    public JsonDeserializer(Class<T> type) {
        this.type = type;
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        return data == null ? null : Json.fromBytes(data, type);
    }
}
