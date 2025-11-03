# Real-Time Order Analytics Platform (RTA-CDC)

## 1. Overview

This document provides a comprehensive overview of the Real-Time Order Analytics Platform (RTA-CDC), a system designed to capture, process, and analyze order data in near real-time. It serves as a guide for understanding the system's architecture, requirements, and implementation.

### 1.1. System Description

The RTA-CDC platform is a resilient and auditable data pipeline that captures changes from an operational PostgreSQL database using Change Data Capture (CDC). These changes are streamed through Apache Kafka, enriched, and aggregated in a stream processing layer. The resulting metrics are then persisted to analytics sinks and exposed to business users via a low-latency dashboard API.

The primary business outcomes of this platform are:
- Near real-time visibility into orders and revenue by region and product.
- Decoupling of OLTP from analytics workloads to reduce production risk and load.
- A replayable event history for audits and system rebuilds.
- A foundation for downstream use cases such as fraud detection, machine learning models, and SLA monitoring.

### 1.2. High-Level Architecture

The RTA-CDC platform consists of the following core components:

1.  **OLTP Database (PostgreSQL):** The source of truth for order and user data.
2.  **Debezium (Kafka Connect):** Captures row-level changes from the PostgreSQL Write-Ahead Log (WAL) and streams them to Kafka topics.
3.  **Apache Kafka:** A durable and scalable event backbone for streaming data.
4.  **Schema Registry:** Manages Avro/Protobuf schemas and enforces compatibility.
5.  **Stream Processor (Kafka Streams or Flink):** Performs data enrichment, joins, windowed aggregations, and other real-time computations.
6.  **Sink Connectors (JDBC, Elasticsearch, Redis):** Persist processed metrics to various analytics data stores.
7.  **API/Dashboard:** A RESTful service that exposes the processed metrics to end-users.
8.  **Monitoring Stack (Prometheus, Grafana):** Provides observability into the health and performance of the pipeline.
9.  **CI/CD & Test Harness:** Automated pipelines for building, testing, and deploying the system.

## 2. Requirements

This section outlines the functional and non-functional requirements of the RTA-CDC platform.

### 2.1. Functional Requirements

- **FR1:** Capture and publish INSERT/UPDATE/DELETE events on `orders` and `users` tables to Kafka via Debezium.
- **FR2:** The stream processor must join order events with the latest user data to compute region-specific metrics.
- **FR3:** Produce windowed aggregates with configurable time windows (e.g., 1m, 5m, 1h).
- **FR4:** Persist metric snapshots to an analytics PostgreSQL database and populate a Redis cache for API reads.
- **FR5:** Provide a REST API for querying region metrics, top customers, and recent orders.
- **FR6:** Implement a Dead Letter Queue (DLQ) and associated tooling to inspect and replay events.
- **FR7:** Support schema evolution with backward compatibility.
- **FR8:** Provide monitoring dashboards and alerts for pipeline health.

### 2.2. Non-Functional Requirements

- **Latency:** 95% of events should be visible on the dashboard within 5 seconds of the database transaction.
- **Availability:** The pipeline must have 99.9% availability.
- **Durability:** Kafka topics should have a retention period of at least 14 days, with backups.
- **Throughput:** The system should initially handle 500 events per second and be scalable to 5,000 events per second.
- **Security:** Implement TLS for data in transit, Role-Based Access Control (RBAC), and use a secure secret management solution like HashiCorp Vault.
- **Compliance:** Mask Personally Identifiable Information (PII) and maintain audit logs.
- **Observability:** The system must provide metrics, traces, and logs for monitoring and alerting.

## 3. Implementation Guide

This section provides a step-by-step guide to implementing the RTA-CDC platform from scratch.

### 3.1. Prerequisites

- Docker and Docker Compose
- Java 17 or later
- Apache Maven
- Git

### 3.2. Step 1: Environment Setup

1.  **Clone the Repository:**
    ```bash
    git clone <repository-url>
    cd kafka-cdc
    ```

2.  **Initialize Docker Compose:**
    Create a `docker-compose.yml` file to define the services for the entire stack. This should include:
    - Zookeeper
    - Kafka
    - Schema Registry
    - Kafka Connect
    - PostgreSQL (for both OLTP and analytics)
    - Redis
    - Prometheus
    - Grafana

    You can find a complete `docker-compose.yml` file in the `rta-cdc-complete` directory.

### 3.3. Step 2: Configure PostgreSQL and Debezium

1.  **Initialize the OLTP Database:**
    Create an `init.sql` file in the `postgres` directory to define the `orders` and `users` tables. Also, create a `seed.sql` file to populate the tables with some initial data.

2.  **Configure Debezium:**
    Create a JSON configuration file for the Debezium PostgreSQL connector (e.g., `debezium-postgres-orders.json`). This file will specify the database connection details, the tables to capture, and the Kafka topics to write to.

### 3.4. Step 3: Develop the Stream Processing Application

You can use either Kafka Streams or Apache Flink for stream processing. The `rta-cdc-complete` directory contains a Spring Boot application using Kafka Streams.

1.  **Create a Spring Boot Project:**
    Use the Spring Initializr to create a new Spring Boot project with the following dependencies:
    - Spring for Apache Kafka
    - Kafka Streams

2.  **Implement the Topology:**
    Define a Kafka Streams topology to:
    - Consume data from the `orders` and `users` topics.
    - Join the two streams to enrich order data with user information.
    - Group the data by region and perform windowed aggregations (e.g., total orders, total revenue).
    - Write the aggregated metrics to an `order_metrics` topic.

### 3.5. Step 4: Set Up Sink Connectors

1.  **JDBC Sink Connector:**
    Configure a JDBC sink connector to consume data from the `order_metrics` topic and write it to a summary table in the analytics PostgreSQL database.

2.  **Redis Sink (Optional):**
    You can create a small consumer application to write the latest metrics to a Redis cache for faster API access.

### 3.6. Step 5: Create the API and Dashboard

1.  **Develop a REST API:**
    Create a Spring Boot controller to expose endpoints for querying the metrics from the analytics database or Redis.

2.  **Set Up Grafana Dashboards:**
    Configure Grafana to visualize the metrics from Prometheus. Create dashboards to monitor:
    - Kafka consumer lag
    - Stream processing throughput
    - End-to-end latency

### 3.7. Step 6: Testing

1.  **Unit Tests:**
    Write unit tests for the stream processing logic using `TopologyTestDriver`.

2.  **Integration Tests:**
    Use Testcontainers to write integration tests that spin up the entire stack in Docker and validate the end-to-end data flow.

## 4. Directory Structure

```
.
├── rta-cdc-complete
│   ├── docker-compose.yml
│   ├── prometheus.yml
│   ├── connectors
│   │   ├── debezium-postgres-orders.json
│   │   └── jdbc-sink-order-metrics.json
│   ├── postgres
│   │   ├── init.sql
│   │   └── seed.sql
│   └── rta-spring-app
│       ├── src
│       │   └── main
│       │       ├── java
│       │       └── resources
│       └── pom.xml
└── README.md
```

## 5. Usage

1.  **Start the Environment:**
    ```bash
    docker-compose up -d
    ```

2.  **Register the Connectors:**
    ```bash
    ./register_connectors.sh
    ```

3.  **Run the Spring Boot Application:**
    ```bash
    cd rta-spring-app
    mvn spring-boot:run
    ```

4.  **Access the API:**
    The API will be available at `http://localhost:8080`.

5.  **View the Grafana Dashboard:**
    Access Grafana at `http://localhost:3000`.
