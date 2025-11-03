k ]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]aqqq # RTA-CDC Complete PoC (Spring Boot + Kafka Streams + Debezium/Connect + Schema Registry)

This repository contains an enhanced PoC implementing the RTA-CDC design:
- PostgreSQL source (orders, users)
- Debezium connector -> Kafka topics (Avro serialized via Schema Registry)
- Kafka Streams hosted inside a Spring Boot application: enrichment (join with users), dedup handling, windowed aggregations (1-minute), persisting aggregates to analytics Postgres and publishing metrics to `order_metrics` topic
- Kafka Connect JDBC sink example for analytics (alternative to app-side persistence)
- Redis consumer to cache metrics for low-latency API reads
- DLQ tooling, Prometheus/Grafana basics, scripts to register connectors, and Avro schemas

## Quickstart (dev)

1. Start stack:
   ```bash
   docker-compose up -d --build
   ```
2. Wait for services: Kafka, Schema Registry, Connect, Postgres.
3. Seed Postgres:
   ```bash
   docker exec -i $(docker ps -q -f ancestor=postgres:15) psql -U debezium -d ordersdb -f /docker-entrypoint-initdb.d/seed.sql
   ```
4. Register connectors:
   ```bash
   ./register_connectors.sh
   ```
5. Build the Spring Boot app:
   ```bash
   cd rta-spring-app
   mvn -B package -DskipTests
   docker build -t rta-spring-app:local .
   docker run --network host -e SPRING_KAFKA_BOOTSTRAP_SERVERS=localhost:9092 rta-spring-app:local
   ```
6. Produce sample orders (insert into Postgres or use a producer). Debezium will publish to Kafka; streams app will process and persist metrics to analytics DB and `order_metrics` topic.
7. Verify metrics: REST API `http://localhost:8080/api/metrics/region` and Postgres `analytics.order_metrics_snapshot`.

## Notes & caveats
- This PoC is intended for dev/testing and demonstrates core requirements from the project PDFs. For production: move secrets to Vault, enable TLS/mTLS, run multi-broker Kafka, set appropriate replication factors, switch Connect plugins and images to your hardened builds, and switch to fully-managed monitoring and alerting.
- Streams app uses exactly-once semantics for Kafka writes; DB persistence is done via JPA inside stream foreach which is pragmatic for PoC but not ideal at scale. Consider Flink with 2PC sink or Kafka Connect JDBC sink for production-grade exactly-once to DB.
