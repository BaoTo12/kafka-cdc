package com.example.rta.streams;

import com.example.rta.entity.MetricEntity;
import com.example.rta.repository.MetricRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Properties;

@Configuration
public class StreamsTopology {

    private final MetricRepository metricRepository;
    private final ObjectMapper mapper = new ObjectMapper();

    public StreamsTopology(MetricRepository metricRepository) {
        this.metricRepository = metricRepository;
    }

    @Bean(name = "kafkaStreams")
    public KafkaStreams kafkaStreams(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrap) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-analytics-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);

        StreamsBuilder builder = new StreamsBuilder();

        KTable<String, String> users = builder.table("users", Consumed.with(Serdes.String(), Serdes.String()));
        KStream<String, String> orders = builder.stream("orders", Consumed.with(Serdes.String(), Serdes.String()));

        KStream<String, String> paid = orders.filter((k, v) -> {
            try {
                JsonNode node = mapper.readTree(v);
                String status = node.get("status").asText();
                return "PAID".equalsIgnoreCase(status);
            } catch (Exception e) {
                return false;
            }
        });

        KStream<String, String> enriched = paid.leftJoin(users, (orderJson, userJson) -> {
            try {
                JsonNode o = mapper.readTree(orderJson);
                JsonNode u = userJson == null ? null : mapper.readTree(userJson);
                String region = (u != null && u.has("region")) ? u.get("region").asText() : "unknown";
                ((com.fasterxml.jackson.databind.node.ObjectNode) o).put("region", region);
                return mapper.writeValueAsString(o);
            } catch (Exception ex) {
                return null;
            }
        }, Joined.with(Serdes.String(), Serdes.String(), Serdes.String())).filter((k, v) -> v != null);

        KStream<String, String> byRegion = enriched.selectKey((k, v) -> {
            try {
                JsonNode e = mapper.readTree(v);
                return e.has("region") ? e.get("region").asText() : "unknown";
            } catch (Exception ex) {
                return "unknown";
            }
        });

        TimeWindows windows = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1));

        KTable<Windowed<String>, Aggregation> agg = byRegion.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(windows)
                .aggregate(
                        Aggregation::new,
                        (region, value, aggVal) -> {
                            try {
                                JsonNode e = mapper.readTree(value);
                                double amount = e.get("amount").asDouble();
                                aggVal.totalOrders += 1;
                                aggVal.totalRevenue += amount;
                                aggVal.avgOrderValue = aggVal.totalOrders == 0 ? 0.0 : aggVal.totalRevenue / aggVal.totalOrders;
                                return aggVal;
                            } catch (Exception ex) {
                                return aggVal;
                            }
                        },
                        Materialized.with(Serdes.String(), Serdes.serdeFrom(new JsonSerializer<>(), new JsonDeserializer<>(Aggregation.class)))
                );

        agg.toStream().foreach((windowedKey, aggregation) -> {
            try {
                String region = windowedKey.key();
                Instant start = Instant.ofEpochMilli(windowedKey.window().start());
                Instant end = Instant.ofEpochMilli(windowedKey.window().end());
                MetricEntity me = new MetricEntity();
                me.setRegion(region);
                me.setWindowStart(OffsetDateTime.ofInstant(start, ZoneOffset.UTC));
                me.setWindowEnd(OffsetDateTime.ofInstant(end, ZoneOffset.UTC));
                me.setTotalOrders(aggregation.totalOrders);
                me.setTotalRevenue(aggregation.totalRevenue);
                me.setAvgOrderValue(aggregation.avgOrderValue);
                me.setGeneratedAt(OffsetDateTime.now(ZoneOffset.UTC));
                metricRepository.save(me);
            } catch (Exception ex) {
                ex.printStackTrace();
            }
        });

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.cleanUp();
        streams.start();
        return streams;
    }

    public static class Aggregation {
        public Long totalOrders = 0L;
        public Double totalRevenue = 0.0;
        public Double avgOrderValue = 0.0;

        public Aggregation() {
        }
    }
}
