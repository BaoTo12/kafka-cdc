# RTA-CDC Architecture and Implementation Guide

This document provides a detailed overview of the Real-Time Order Analytics Platform (RTA-CDC) architecture and a comprehensive guide to its implementation.

## 1. System Architecture

The RTA-CDC platform is designed as a distributed, event-driven architecture that leverages the power of Change Data Capture (CDC), Apache Kafka, and stream processing to deliver real-time analytics.

### 1.1. Core Components

The following diagram illustrates the high-level architecture of the system:

```
+-----------------+      +-----------------------+      +-----------------+      +-----------------------+      +-----------------+
|                 |      |                       |      |                 |      |                       |      |                 |
|   PostgreSQL    +------>      Debezium         +------>     Kafka     +------>   Stream Processor    +------>      Sinks      |
|      (OLTP)     |      |     (Kafka Connect)   |      |                 |      |   (Kafka Streams)   |      |  (DB, Redis)    |
|                 |      |                       |      |                 |      |                       |      |                 |
+-----------------+      +-----------------------+      +-----------------+      +-----------------------+      +-----------------+
        |                                                                                                    ^
        |                                                                                                    |
        +----------------------------------------------------------------------------------------------------+ expose metrics via API
```

**1. PostgreSQL (OLTP):**
- The primary operational database where order and user data is stored.
- It is the source of truth for the entire system.

**2. Debezium (Kafka Connect):**
- A CDC tool that captures row-level changes (INSERTs, UPDATEs, DELETEs) from the PostgreSQL Write-Ahead Log (WAL).
- It publishes these changes as events to Kafka topics in a standardized format.

**3. Apache Kafka:**
- A distributed streaming platform that acts as the central nervous system of the architecture.
- It provides a durable and scalable buffer for the change events, decoupling the source database from the downstream consumers.

**4. Stream Processor (Kafka Streams):**
- A client library for building real-time applications and microservices.
- It consumes the raw change events from Kafka, performs transformations (joins, aggregations, filtering), and enriches the data.
- In this architecture, it is used to join the `orders` and `users` streams, calculate rolling metrics, and output the results to a new Kafka topic.

**5. Sinks (PostgreSQL, Redis):**
- Downstream systems that consume the processed data from Kafka.
- **PostgreSQL (Analytics):** A separate database used to store the aggregated metrics for historical analysis and reporting.
- **Redis:** An in-memory data store used to cache the latest metrics for low-latency access by the API.

**6. API/Dashboard:**
- A RESTful API that exposes the processed metrics to end-users.
- A web-based dashboard (e.g., built with Grafana) that visualizes the real-time metrics.

### 1.2. Data Flow

1.  A new order is created in the PostgreSQL OLTP database.
2.  Debezium captures this change from the WAL and publishes a corresponding event to the `orders` Kafka topic.
3.  The Kafka Streams application consumes the event from the `orders` topic.
4.  It also consumes the `users` topic to get the latest user data.
5.  The application joins the order event with the user data to enrich the order with user information (e.g., region).
6.  It then performs a windowed aggregation on the enriched stream to calculate metrics like total orders and revenue per region.
7.  The calculated metrics are published to the `order_metrics` Kafka topic.
8.  A JDBC sink connector consumes the metrics from the `order_metrics` topic and writes them to the analytics PostgreSQL database.
9.  A Redis consumer (or another sink connector) consumes the same metrics and updates the Redis cache.
10. The API serves the metrics to the dashboard, which queries either the analytics database or the Redis cache.

## 2. Implementation Guide

This section provides a more detailed, step-by-step guide to implementing the RTA-CDC platform.

### 2.1. Step 1: Set Up the Docker Environment

Create a `docker-compose.yml` file with the following services:

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.1
    # ... (ports and environment variables)

  kafka:
    image: confluentinc/cp-kafka:7.4.1
    # ... (ports, environment variables, and dependencies)

  schema-registry:
    image: confluentinc/cp-schema-registry:7.4.1
    # ... (ports, environment variables, and dependencies)

  connect:
    image: confluentinc/cp-kafka-connect:7.4.1
    # ... (ports, environment variables, and dependencies)

  postgres:
    image: postgres:15
    # ... (ports, environment variables, and volumes)

  redis:
    image: redis:7
    # ... (ports)

  prometheus:
    image: prom/prometheus:v2.45.0
    # ... (ports and volumes)

  grafana:
    image: grafana/grafana:9.5.7
    # ... (ports and dependencies)
```

### 2.2. Step 2: Configure Debezium and Connectors

Create a `connectors` directory and add the following JSON configuration files:

**`debezium-postgres-orders.json`**
```json
{
  "name": "debezium-postgres-orders",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "user",
    "database.password": "password",
    "database.dbname": "ordersdb",
    "database.server.name": "ordersdb-server",
    "table.include.list": "public.orders,public.users",
    "plugin.name": "pgoutput"
  }
}
```

**`jdbc-sink-order-metrics.json`**
```json
{
  "name": "jdbc-sink-order-metrics",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "topics": "order_metrics",
    "connection.url": "jdbc:postgresql://postgres:5432/analytics",
    "connection.user": "user",
    "connection.password": "password",
    "auto.create": "true",
    "auto.evolve": "true",
    "insert.mode": "upsert",
    "pk.mode": "record_value",
    "pk.fields": "window_start,window_end,region"
  }
}
```

### 2.3. Step 3: Implement the Kafka Streams Application

Here is a code snippet from the `StreamsTopology.java` file that shows how to implement the stream processing logic:

```java
@Component
public class StreamsTopology {

    @Autowired
    public void buildTopology(StreamsBuilder streamsBuilder) {
        KTable<String, User> users = streamsBuilder.table("users", Consumed.with(Serdes.String(), userSerde()));

        KStream<String, Order> orders = streamsBuilder.stream("orders", Consumed.with(Serdes.String(), orderSerde()));

        KStream<String, EnrichedOrder> enriched = orders.leftJoin(users, (order, user) -> EnrichedOrder.from(order, user));

        KTable<Windowed<String>, RegionAgg> agg = enriched
                .groupBy((k, v) -> v.getRegion(), Grouped.with(Serdes.String(), enrichedOrderSerde()))
                .windowedBy(TimeWindows.of(Duration.ofMinutes(1)))
                .aggregate(
                        RegionAgg::new,
                        (k, v, aggVal) -> aggVal.add(v.getAmount()),
                        Materialized.as("region-agg-store")
                );

        agg.toStream().to("order_metrics", Produced.with(windowedSerde(), regionAggSerde()));
    }
}
```

### 2.4. Step 4: Run the Application

1.  **Start the Docker containers:**
    ```bash
    docker-compose up -d
    ```

2.  **Register the connectors:**
    You can use a script to register the connectors with the Kafka Connect REST API.

3.  **Run the Kafka Streams application:**
    ```bash
    mvn spring-boot:run
    ```

This guide provides a more in-depth look at the architecture and implementation of the RTA-CDC platform. For more details, you can refer to the source code in the `rta-cdc-complete` directory.
