# Pedidos Saga | Event-driven microservices

[Português](README.md) · [Validation and evidence](docs/VALIDACAO.md)

Distributed order processing system built with **Java 17, Spring Boot, Apache Kafka and orchestrated Saga Pattern**. Independent services coordinate product validation, payment and inventory through asynchronous events and compensating operations when a step fails.

## Technical highlights

- Five microservices, eleven application topics and five Kafka consumer groups.
- Independent persistence: MongoDB for orders and events; PostgreSQL for products, payments and inventory.
- Transaction correlation using `transactionId` and `orderId`, with an event history and final status accessible through a REST API.
- Reverse-order compensation, including inventory restoration following a partial update failure.
- Docker Compose environment with externalized credentials, persistent volumes and localhost-only published ports.
- Python/Gradle Wrapper pipeline for full or selective application and image builds.

## Architecture

```mermaid
flowchart LR
    Client[REST Client] --> O[Order Service]
    O --> M[(MongoDB)]
    O -->|start-saga| K{{Apache Kafka}}
    K <--> S[Orchestrator Service]
    K <--> P[Product Validation Service]
    K <--> Pay[Payment Service]
    K <--> I[Inventory Service]
    P --> PD[(Product PostgreSQL)]
    Pay --> PY[(Payment PostgreSQL)]
    I --> ID[(Inventory PostgreSQL)]
    K -->|notify-ending| O
    K -.-> R[Redpanda Console]
```

| Service | Responsibility | Local port | Persistence |
|---|---|---:|---|
| `order-service` | Accept orders, start Saga, query events | 3000 | MongoDB 7.0 |
| `orchestrator-service` | Coordinate steps and compensation | 9080 | No dedicated database in Compose |
| `product-validation-service` | Validate products | 8090 | PostgreSQL 16 |
| `payment-service` | Process and compensate payment in the workflow | 8091 | PostgreSQL 16 |
| `inventory-service` | Update and restore inventory | 8092 | PostgreSQL 16 |

```mermaid
sequenceDiagram
    participant O as Order Service
    participant S as Orchestrator
    participant P as Product Validation
    participant A as Payment
    participant I as Inventory
    O->>S: start-saga
    S->>P: product-validation-success
    P-->>S: orchestrator (SUCCESS)
    S->>A: payment-success
    A-->>S: orchestrator (SUCCESS)
    S->>I: inventory-success
    alt Stock available
        I-->>S: orchestrator (SUCCESS)
        S->>S: finish-success
        S-->>O: notify-ending (SUCCESS)
    else Inventory failure
        I-->>S: orchestrator (ROLLBACK_PENDING)
        S->>I: inventory-fail
        I-->>S: orchestrator (FAIL)
        S->>A: payment-fail
        A-->>S: orchestrator (FAIL)
        S->>P: product-validation-fail
        P-->>S: orchestrator (FAIL)
        S->>S: finish-fail
        S-->>O: notify-ending (FAIL)
    end
```

Arrows represent asynchronous Kafka messages rather than service-to-service HTTP calls. Topics ending in `-success` or `-fail` carry execution or compensation commands; step outcomes are returned to the orchestrator. Saga uses local transactions and compensating actions rather than one distributed ACID transaction.

## Technology stack

Java 17 · Spring Boot 3.1.2 · Spring Kafka 3.0.9 · Apache Kafka 2.3.0 · ZooKeeper · Spring Data JPA · Hibernate 6.2.6.Final · Spring Data MongoDB · PostgreSQL 16 · MongoDB 7.0 · Spring Web · Springdoc OpenAPI 2.0.4 (Order Service) · Gradle Wrapper · Lombok · Docker Compose · Redpanda Console 3.15.0 · Python.

## Run locally

Prerequisites: JDK 17 (including `javac`), Python 3.10+, Docker with Compose v2, and access to dependency repositories and image registries. Run from the repository root containing `build.py` and `docker-compose.yml`. On Windows use `py -3` in place of `python` if needed; on Linux/macOS use `python3` if needed.

```sh
python scripts/configurar_local.py
python build.py --check-only
python build.py --clean --build-only
```

The setup script creates `.env` and the Kafka volume without printing passwords. It preserves compatible existing configuration. Never publish `.env` or reuse volumes belonging to another project.

Start infrastructure first:

```sh
docker compose up -d --no-build order-db product-db payment-db inventory-db kafka redpanda-console
docker compose ps
```

Check database and broker readiness, not merely container status. Then start applications:

```sh
docker compose up -d --no-build --no-deps order-service orchestrator-service product-validation-service payment-service inventory-service
docker compose logs --tail=100 order-service orchestrator-service product-validation-service payment-service inventory-service
```

Wait until all five applications have started and partitions have been assigned before submitting orders. Startup may take a few minutes depending on the host.

| Interface | Local address |
|---|---|
| Order API | http://localhost:3000 |
| OpenAPI (Springdoc default path) | http://localhost:3000/swagger-ui/index.html |
| Redpanda Console | http://localhost:9081 |
| External Kafka listener | localhost:9092 |

The internal Kafka listener is `kafka:29092`. Database ports are 27017 (MongoDB), 15434 (products), 5433 (payments) and 5434 (inventory). Container names and ports are fixed; avoid conflicts with other installations.

Selective build without restarting containers:

```sh
python build.py --build-only order-service
```

Stop the environment while retaining volumes:

```sh
docker compose stop
```

## REST API

| Method | Route | Purpose |
|---|---|---|
| POST | `/orders` | Start asynchronous processing |
| GET | `/events?orderId=<id>` | Find event by order |
| GET | `/events?transactionId=<id>` | Find event by transaction |
| GET | `/events/all` | List events |

Example JSON body for `POST /orders`:

```json
{
  "products": [
    { "product": { "code": "MUSIC", "unitValue": 50 }, "quantity": 1 }
  ]
}
```

The initial response includes the order identifier. Query the event until the Saga completes. A fresh installation seeds BOOKS (2), COMIC_BOOKS (4), MOVIES (5) and MUSIC (9).

## Validation evidence

On December 14, 2026, the same nine scenarios passed across three runs: manual validation (9/9), automated regression (9/9) and isolated fresh-database validation (9/9). This represents **27 passed checks**, not 27 distinct scenarios. Fresh validation reused previously built images. A restart test preserved all 24 compared events and the inventory snapshot.

| Scenario | Expected outcome |
|---|---|
| TC01 · Single-product order | SUCCESS |
| TC02 · Multi-product order | SUCCESS |
| TC03 · Unknown product | FAIL |
| TC04 · Zero amount | FAIL |
| TC05 · Insufficient stock | FAIL with compensation |
| TC06 · Partial inventory update | FAIL with compensation and inventory restored |
| TC07 · Empty product list | FAIL |
| TC08 · Transaction lookup | Same event as order lookup |
| TC09 · Event list | Seven new events: 2 SUCCESS, 5 FAIL |

![Kafka topics](docs/evidence/redpanda/02-kafka-topics.png)

![Kafka consumer groups](docs/evidence/redpanda/03-consumer-groups.png)

![Kafka compensation event](docs/evidence/redpanda/07-finish-fail.png)

[Detailed validation and evidence index](docs/VALIDACAO.md).

## Technical scope

This local configuration uses a single broker, Kafka PLAINTEXT communication and relational `ddl-auto: update`. Production deployments would require authentication, TLS, versioned migrations and availability strategies based on system requirements. The recorded checks do not establish load capacity, broker fault tolerance, exactly-once delivery or unit-test coverage.
