package ru.praktikum.common.json;

import org.apache.kafka.common.serialization.Serializer;

/** Kafka-сериализатор объектов в JSON. */
public class JsonSerializer<T> implements Serializer<T> {

    @Override
    public byte[] serialize(String topic, T data) {
        return data == null ? null : Json.toBytes(data);
    }
}
