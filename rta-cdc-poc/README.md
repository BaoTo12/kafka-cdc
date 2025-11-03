# RTA-CDC PoC Repository

This repository contains a runnable PoC of the Real-Time Order Analytics (CDC -> Kafka -> Streams -> Sink) pipeline.

## Contents
- `docker-compose.yml` - local stack (Zookeeper, Kafka, Connect, Postgres, Redis, Prometheus, Grafana, Streams app stub)
- `connectors/` - example connector JSON configs
- `schemas/` - Avro schema files (reference)
- `postgres/` - init and seed SQL scripts
- `streams-app/` - Kafka Streams Java app (Maven)

## Quickstart (development)
1. Start Docker Compose:
   ```bash
   docker-compose up -d
   ```
2. Initialize Postgres:
   ```bash
   docker exec -i $(docker ps -q -f ancestor=postgres:15) psql -U debezium -d ordersdb -f /var/lib/postgresql/init.sql
   ```
   Alternatively copy and run `postgres/init.sql` and `postgres/seed.sql` using psql.
3. Build and run the streams app:
   ```bash
   cd streams-app
   mvn -B package
   docker build -t rta-streams-app:local .
   docker run --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 rta-streams-app:local
   ```
4. (Optional) Register connectors by POSTing JSON in `connectors/` to Connect REST `http://localhost:8083/connectors`.

## Notes
- For simplicity this PoC uses JSON converters (no Schema Registry required). For production use Avro + Schema Registry.
- The streams app reads from `users` and `orders` topics and writes aggregated metrics to `order_metrics` topic.
