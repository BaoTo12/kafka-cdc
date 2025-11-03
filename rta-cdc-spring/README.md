# RTA-CDC Spring Boot Full Implementation (PoC)

This repository implements a Spring Boot based Kafka Streams application that consumes CDC-style JSON messages from `orders` and `users` topics and computes windowed metrics persisted to Postgres.

## Quickstart (dev)

1. Start stack:
   ```
   docker-compose up -d
   ```
   This starts Kafka, Schema Registry, Connect, Postgres.

2. Seed Postgres (initial schema & sample data):
   ```
   docker exec -i $(docker ps -q -f ancestor=postgres:15) psql -U debezium -d ordersdb -f /docker-entrypoint-initdb.d/init.sql
   docker exec -i $(docker ps -q -f ancestor=postgres:15) psql -U debezium -d ordersdb -f /docker-entrypoint-initdb.d/seed.sql
   ```

3. Register connectors:
   ```
   ./register_connectors.sh
   ```

4. Build and run Spring Boot app:
   ```
   cd rta-spring-app
   mvn -B package
   docker build -t rta-spring-app:local .
   docker run --network host -e SPRING_KAFKA_BOOTSTRAP_SERVERS=localhost:9092 rta-spring-app:local
   ```

5. Produce sample data (either insert into Postgres so Debezium picks it up, or use scripts/produce_sample_cdc.py to write messages directly to topics).

6. Check metrics:
   - REST API: `http://localhost:8080/api/metrics/region`
   - Postgres analytics DB: `analytics.order_metrics_snapshot` table

Notes:
- This PoC uses JSON converters for Connect to avoid the overhead of Schema Registry & Avro in local dev. For production, switch to Avro & Schema Registry and update serializers/deserializers accordingly.
- The Streams topology persists aggregates by invoking a JPA repository inside the Streams foreach. This is a pragmatic choice for PoC but in production prefer sink connectors or transactional sinks.
