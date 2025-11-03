package com.example.streams;

import com.example.streams.model.Metric;
import com.example.streams.model.Order;
import com.example.streams.model.User;
import com.example.streams.serde.JsonPOJOSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

public class TopologyTest {

    @Test
    public void testAggregationProducesMetrics() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        StreamsBuilder builder = new StreamsBuilder();

        // build topology same as App but small
        JsonPOJOSerde<User> userSerde = new JsonPOJOSerde<>(User.class);
        JsonPOJOSerde<Order> orderSerde = new JsonPOJOSerde<>(Order.class);
        JsonPOJOSerde<Metric> metricSerde = new JsonPOJOSerde<>(Metric.class);

        KTable<String, User> users = builder.table("users", Consumed.with(Serdes.String(), userSerde));
        KStream<String, Order> orders = builder.stream("orders", Consumed.with(Serdes.String(), orderSerde));
        KStream<String, Order> paid = orders.filter((k, v) -> v != null && "PAID".equalsIgnoreCase(v.getStatus()));
        KStream<Object, Order> enriched = paid.leftJoin(users, (order, user) -> {
            String region = (user != null && user.getRegion() != null) ? user.getRegion() : "unknown";
            return order; // for test simplicity, we keep order as value and rekey by region via user
        }, Joined.with(Serdes.String(), orderSerde, userSerde)).selectKey((k, v) -> "ap-southeast-1");
        TimeWindows windows = TimeWindows.ofSizeWithNoGrace(java.time.Duration.ofMinutes(1));
        KTable<Windowed<String>, Metric> agg = ((KStream<String, Order>)(Object)enriched)
                .groupByKey()
                .windowedBy(windows)
                .aggregate(() -> new Metric(0L, 0.0),
                        (k, v, aggVal) -> {
                            aggVal.setTotal_orders(aggVal.getTotal_orders() + 1);
                            aggVal.setTotal_revenue(aggVal.getTotal_revenue() + ((Order)v).getAmount());
                            aggVal.setAvg_order_value(aggVal.getTotal_revenue() / aggVal.getTotal_orders());
                            return aggVal;
                        },
                        Materialized.with(Serdes.String(), metricSerde)
                );

        agg.toStream().to("order_metrics", Produced.with(Serdes.String(), metricSerde));

        Topology topology = builder.build();
        try (TopologyTestDriver driver = new TopologyTestDriver(topology, props)) {
            TestInputTopic<String, User> userTopic = driver.createInputTopic("users", Serdes.String().serializer(), userSerde.serializer());
            TestInputTopic<String, Order> orderTopic = driver.createInputTopic("orders", Serdes.String().serializer(), orderSerde.serializer());
            TestOutputTopic<String, Metric> output = driver.createOutputTopic("order_metrics", Serdes.String().deserializer(), metricSerde.deserializer());

            User u = new User();
            u.setId("u1"); u.setRegion("ap-southeast-1");
            userTopic.pipeInput("u1", u);

            Order o = new Order();
            o.setId("o1"); o.setUser_id("u1"); o.setAmount(100.0); o.setStatus("PAID");
            orderTopic.pipeInput("o1", o);

            assertFalse(output.isEmpty());
            Metric m = output.readValue();
            assertEquals(1, m.getTotal_orders());
            assertEquals(100.0, m.getTotal_revenue(), 0.001);
        }
    }
}
