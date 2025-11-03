package com.example.rta.streams;

import com.example.rta.model.OrderDto;
import com.example.rta.model.UserDto;
import com.example.rta.entity.MetricEntity;
import com.example.rta.repository.MetricRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;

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

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreams kafkaStreams() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-analytics-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("SPRING_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, "200");
        StreamsBuilder builder = new StreamsBuilder();

        // KTable users
        KTable<String, String> users = builder.table("users", Consumed.with(Serdes.String(), Serdes.String()));

        // orders stream
        KStream<String, String> orders = builder.stream("orders", Consumed.with(Serdes.String(), Serdes.String()));

        // filter paid
        KStream<String, String> paid = orders.filter((k, v) -> {
            try {
                OrderDto o = mapper.readValue(v, OrderDto.class);
                return o != null && "PAID".equalsIgnoreCase(o.getStatus());
            } catch (Exception e) {
                return false;
            }
        });

        // enrich by joining with users table (user payload is JSON string)
        KStream<String, String> enriched = paid.leftJoin(users,
                (orderJson, userJson) -> {
                    try {
                        OrderDto o = mapper.readValue(orderJson, OrderDto.class);
                        UserDto u = userJson == null ? null : mapper.readValue(userJson, UserDto.class);
                        String region = (u != null && u.getRegion() != null) ? u.getRegion() : "unknown";
                        // construct enriched JSON with region
                        Enriched enrichedObj = new Enriched(o.getId(), o.getUserId(), o.getAmount(), region, o.getCreatedAt());
                        return mapper.writeValueAsString(enrichedObj);
                    } catch (Exception ex) {
                        return null;
                    }
                }, Joined.with(Serdes.String(), Serdes.String(), Serdes.String())
        ).filter((k,v)->v!=null);

        // rekey by region
        KStream<String, String> byRegion = enriched.selectKey((k, v) -> {
            try {
                Enriched e = mapper.readValue(v, Enriched.class);
                return e.getRegion();
            } catch (Exception ex) {
                return "unknown";
            }
        });

        TimeWindows windows = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1));

        KTable<Windowed<String>, Aggregation> agg = byRegion.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(windows)
                .aggregate(
                        () -> new Aggregation(0L, 0.0),
                        (region, value, aggVal) -> {
                            try {
                                Enriched e = mapper.readValue(value, Enriched.class);
                                aggVal.totalOrders += 1;
                                aggVal.totalRevenue += e.getAmount();
                                aggVal.avgOrderValue = aggVal.totalOrders == 0 ? 0.0 : aggVal.totalRevenue / aggVal.totalOrders;
                                return aggVal;
                            } catch (Exception ex) {
                                return aggVal;
                            }
                        },
                        Materialized.with(Serdes.String(), Serdes.serdeFrom(new JsonSerializer<>(), new JsonDeserializer<>(Aggregation.class)))
                );

        // write to order_metrics topic and also persist to DB via side-effect
        agg.toStream().foreach((windowedRegion, aggregation) -> {
            try {
                String region = windowedRegion.key();
                Instant start = Instant.ofEpochMilli(windowedRegion.window().start());
                Instant end = Instant.ofEpochMilli(windowedRegion.window().end());
                MetricEntity me = new MetricEntity();
                me.setRegion(region);
                me.setWindowStart(OffsetDateTime.ofInstant(start, ZoneOffset.UTC));
                me.setWindowEnd(OffsetDateTime.ofInstant(end, ZoneOffset.UTC));
                me.setTotalOrders(aggregation.totalOrders);
                me.setTotalRevenue(aggregation.totalRevenue);
                me.setAvgOrderValue(aggregation.avgOrderValue);
                me.setCreatedAt(OffsetDateTime.now(ZoneOffset.UTC));
                // persist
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

    // helper inner classes
    static class Enriched {
        public String id;
        public String userId;
        public double amount;
        public String region;
        public String createdAt;

        public Enriched() {}
        public Enriched(String id, String userId, double amount, String region, String createdAt) {
            this.id = id; this.userId = userId; this.amount = amount; this.region = region; this.createdAt = createdAt;
        }
        public String getId() { return id; }
        public String getUserId() { return userId; }
        public double getAmount() { return amount; }
        public String getRegion() { return region; }
        public String getCreatedAt() { return createdAt; }
    }

    static class Aggregation {
        public Long totalOrders;
        public Double totalRevenue;
        public Double avgOrderValue;
        public Aggregation() {}
        public Aggregation(Long o, Double r) { this.totalOrders = o; this.totalRevenue = r; this.avgOrderValue = o==0?0.0:r/o; }
    }
}
