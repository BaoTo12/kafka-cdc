package com.example.streams;

import com.example.streams.model.EnrichedOrder;
import com.example.streams.model.Metric;
import com.example.streams.model.Order;
import com.example.streams.model.User;
import com.example.streams.serde.JsonPOJOSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;

public class App {
    public static void main(String[] args) {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-analytics-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JsonPOJOSerde.class.getName());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);

        StreamsBuilder builder = new StreamsBuilder();

        JsonPOJOSerde<User> userSerde = new JsonPOJOSerde<>(User.class);
        JsonPOJOSerde<Order> orderSerde = new JsonPOJOSerde<>(Order.class);
        JsonPOJOSerde<Metric> metricSerde = new JsonPOJOSerde<>(Metric.class);

        KTable<String, User> users = builder.table("users", Consumed.with(Serdes.String(), userSerde));

        KStream<String, Order> orders = builder.stream("orders", Consumed.with(Serdes.String(), orderSerde));

        KStream<String, Order> paid = orders.filter((k, v) -> v != null && "PAID".equalsIgnoreCase(v.getStatus()));

        KStream<String, EnrichedOrder> enriched = paid.leftJoin(users,
                (order, user) -> {
                    String region = (user != null && user.getRegion() != null) ? user.getRegion() : "unknown";
                    return new EnrichedOrder(order.getId(), order.getUser_id(), order.getAmount(), region, order.getCreated_at());
                },
                Joined.with(Serdes.String(), orderSerde, userSerde)
        );

        KStream<String, EnrichedOrder> byRegion = enriched.selectKey((k, v) -> v.getRegion());

        TimeWindows windows = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1));

        KTable<Windowed<String>, Metric> agg = byRegion.groupByKey(Grouped.with(Serdes.String(), new JsonPOJOSerde<>(EnrichedOrder.class)))
                .windowedBy(windows)
                .aggregate(
                        () -> new Metric(0L, 0.0),
                        (region, order, metric) -> {
                            metric.setTotal_orders(metric.getTotal_orders() + 1);
                            metric.setTotal_revenue(metric.getTotal_revenue() + order.getAmount());
                            metric.setAvg_order_value(metric.getTotal_revenue() / metric.getTotal_orders());
                            return metric;
                        },
                        Materialized.<String, Metric, WindowStore<Bytes, byte[]>>as("region-agg-store").withValueSerde(metricSerde)
                );

        agg.toStream().map((windowedKey, metric) -> {
            Metric out = new Metric(metric.getTotal_orders(), metric.getTotal_revenue());
            out.setRegion(windowedKey.key());
            out.setWindow_start(Instant.ofEpochMilli(windowedKey.window().start()).toString());
            out.setWindow_end(Instant.ofEpochMilli(windowedKey.window().end()).toString());
            return KeyValue.pair(windowedKey.key(), out);
        }).to("order_metrics", Produced.with(Serdes.String(), metricSerde));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.cleanUp();
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }
}
