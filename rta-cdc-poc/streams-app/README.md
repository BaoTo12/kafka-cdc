# Streams App

This is a lightweight Kafka Streams PoC that reads from `users` and `orders` topics and writes aggregated metrics to `order_metrics`.

## Run locally (unit test)
- Build: `mvn -B package`
- Run unit tests: `mvn test`

## Run against local Kafka
- Build jar: `mvn -B package`
- Build docker image: `docker build -t rta-streams-app:local .`
- Run (example):
  `docker run --network host -e KAFKA_BOOTSTRAP_SERVERS=localhost:9092 rta-streams-app:local`
