package com.example.rta.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

public class JsonSerializer<T> implements Serializer<T> {
    private final ObjectMapper mapper = new ObjectMapper();
    @Override
    public byte[] serialize(String topic, T data) {
        try {
            if (data == null) return null;
            return mapper.writeValueAsBytes(data);
        } catch (Exception e) { throw new RuntimeException(e); }
    }
    @Override public void configure(Map<String, ?> configs, boolean isKey) {}
    @Override public void close() {}
}

class JsonDeserializer<T> implements Deserializer<T> {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Class<T> clazz;
    public JsonDeserializer(Class<T> clazz) { this.clazz = clazz; }
    @Override
    public T deserialize(String topic, byte[] data) {
        try {
            if (data == null) return null;
            return mapper.readValue(data, clazz);
        } catch (Exception e) { throw new RuntimeException(e); }
    }
    @Override public void configure(Map<String, ?> configs, boolean isKey) {}
    @Override public void close() {}
}
