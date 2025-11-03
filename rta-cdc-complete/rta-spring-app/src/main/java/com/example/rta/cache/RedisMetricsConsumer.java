package com.example.rta.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.CommandLineRunner;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class RedisMetricsConsumer implements CommandLineRunner {
    private final RedisTemplate<String, String> redis;
    private final ObjectMapper mapper = new ObjectMapper();

    public RedisMetricsConsumer(RedisTemplate<String, String> redis){this.redis=redis;}

    @KafkaListener(topics = "order_metrics", groupId = "redis-cache-consumer")
    public void listen(ConsumerRecord<String, String> record){
        try {
            String value = record.value();
            var node = mapper.readTree(value);
            String key = String.format("metrics:region:%s:%s", node.get("region").asText(), node.get("window_start").asText());
            redis.opsForValue().set(key, value);
            redis.expire(key, java.time.Duration.ofMinutes(10));
        } catch (Exception e){
            e.printStackTrace();
        }
    }

    @Override
    public void run(String... args) throws Exception {
        // no-op
    }
}
