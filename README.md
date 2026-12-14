# LYAPUNOV

### Distributed Event Reliability & Fault-Verification Platform

> A distributed event delivery system that tests message reliability, ordering, and recovery under real-world failures.

[![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk\&logoColor=white)](https://www.oracle.com/java/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B-336791?logo=postgresql\&logoColor=white)](https://www.postgresql.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7%2B-231F20?logo=apachekafka\&logoColor=white)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker\&logoColor=white)](https://www.docker.com/)
[![Linux](https://img.shields.io/badge/Linux-Systems%20Tooling-FCC624?logo=linux\&logoColor=black)](https://www.linux.org/)

---
# LYAPUNOV
### Distributed Event Reliability & Fault Verification Platform

A Java-based distributed event processing system built to improve delivery reliability, handle failures and verify event consistency using PostgreSQL and Apache Kafka.

![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Kafka](https://img.shields.io/badge/Apache_Kafka-3.7-black?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue?logo=postgresql)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![Maven](https://img.shields.io/badge/Maven-Build-C71A36?logo=apachemaven)

---

## Overview

In distributed systems, events can be lost, delivered multiple times, processed out of order or interrupted by service failures.

LYAPUNOV addresses these challenges through a reliable event-processing pipeline featuring a transactional outbox, background workers, retry mechanisms, consumer deduplication, monitoring and deterministic fault verification.

## Architecture

```mermaid
flowchart TD
    A["Application / CLI"] --> B["REST API"]
    B --> C[("PostgreSQL<br/>Transactional Outbox")]
    C --> D["Outbox Relay Worker"]
    D --> E[("Apache Kafka")]
    E --> F["Kafka Consumer"]
    F --> G[("Consumer Inbox")]
    G --> H["Idempotent Processing"]
    G --> I[("Dead Letter Storage")]

    D --> J[("Event History")]
    D --> K[("Worker Heartbeats")]
    K --> L["Metrics Exporter"]
    L --> M["Prometheus"]
    M --> N["Grafana"]

    E -.-> O["Fault Simulation"]
    O --> P["Event Verification"]
    P --> Q["Experiment Reports"]
```

## How It Works

1. **Event Creation:** Applications submit events through the REST API or outbox repository.
2. **Persistence:** Events are stored in PostgreSQL before asynchronous delivery.
3. **Event Claiming:** Background workers claim eligible events using time-limited leases and claim tokens.
4. **Publishing:** Workers publish events to Apache Kafka.
5. **Retry & Recovery:** Failed deliveries are rescheduled according to retry policies.
6. **Consumer Processing:** Consumers use a persistent inbox to detect duplicate events.
7. **Monitoring:** Worker heartbeats and Prometheus metrics expose operational activity.
8. **Verification:** Fault experiments identify missing, duplicate, unexpected and out-of-order events.

## Key Engineering Features

- Transactional Outbox Pattern
- Apache Kafka Event Publishing
- PostgreSQL Event Persistence
- Worker Leases and Claim-Token Fencing
- Aggregate-Level Sequence Allocation
- Retry Scheduling and Failure Fingerprinting
- Consumer Inbox and Deduplication
- Consumer Dead-Letter Storage
- Event Processing History
- Worker Heartbeats and Metrics
- Deterministic DROP, DUPLICATE and REORDER Simulations
- Event Verification and JSON Experiment Reports
- REST API and Unified CLI

**Delivery model:** At-least-once delivery with consumer-side deduplication. This does not guarantee exactly-once execution of arbitrary external side effects.

## Fault Verification

LYAPUNOV includes a deterministic fault-verification harness.

| Experiment | Purpose |
|---|---|
| DROP | Detect missing events |
| DUPLICATE | Detect repeated events |
| REORDER | Detect ordering violations |

Experiments support reproducible seeds and structured reports.

*Note: These are event-stream simulations, not completed infrastructure-level crash simulations.*

## Technology Stack

| Category | Technologies |
|---|---|
| Language | Java 21 |
| Messaging | Apache Kafka 3.7 |
| Database | PostgreSQL 16 |
| API | Java REST API |
| CLI | Picocli |
| Database Connectivity | JDBC, HikariCP |
| Serialization | Jackson |
| Build | Maven |
| Testing | JUnit 5, Testcontainers |
| Infrastructure | Docker Compose |
| Monitoring | Prometheus, Grafana |

## Getting Started

### Prerequisites
- Java 21
- Docker Desktop
- Git

### Clone

```bash
git clone https://github.com/bagichethan-decode/LYAPUNOV.git
cd LYAPUNOV
```

### Start Infrastructure

```bash
docker compose up --build -d
```

### Check Services

```bash
docker compose ps
```

### Health Check

```bash
curl http://localhost:8080/api/v1/health
```

### Monitoring

- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000`

### Build and Test

Windows:

```powershell
.\mvnw.cmd clean verify
```

Linux/macOS:

```bash
./mvnw clean verify
```

### CLI

```bash
java -jar target/lyapunov-0.1.0-SNAPSHOT-all.jar --help
```

Available commands:

```text
lyapunov status
lyapunov workers list
lyapunov events create
lyapunov events dead
```

The CLI communicates with the separate Reliability API, which defaults to `http://127.0.0.1:8081`. The Docker Compose Health API runs independently on port `8080`.

## Project Structure

```text
LYAPUNOV/
├── docker/
│   ├── grafana/
│   ├── prometheus/
│   ├── migrations/
│   └── init.sql
├── scripts/
├── src/
│   ├── main/java/com/lyapunov/
│   │   ├── api/
│   │   ├── cli/
│   │   ├── worker/
│   │   ├── repository/
│   │   ├── inbox/
│   │   ├── verifier/
│   │   ├── failure/
│   │   ├── metrics/
│   │   └── health/
│   └── test/
├── docker-compose.yml
├── Dockerfile
└── pom.xml
```

## Current Development Focus

- End-to-end worker interruption and recovery testing
- Ordering validation under retries and recovery
- Expanded reliability benchmarks
- CLI and developer experience improvements
- Production deployment and security hardening

---

**LYAPUNOV**  
*Making distributed event reliability observable, recoverable and testable.*

[GitHub Repository](https://github.com/bagichethan-decode/LYAPUNOV)
