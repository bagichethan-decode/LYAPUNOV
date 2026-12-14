# LYAPUNOV

### Distributed Event Reliability & Fault-Verification Platform

> A distributed event delivery system that tests message reliability, ordering, and recovery under real-world failures.

[![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk\&logoColor=white)](https://www.oracle.com/java/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%2B-336791?logo=postgresql\&logoColor=white)](https://www.postgresql.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7%2B-231F20?logo=apachekafka\&logoColor=white)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker\&logoColor=white)](https://www.docker.com/)
[![Linux](https://img.shields.io/badge/Linux-Systems%20Tooling-FCC624?logo=linux\&logoColor=black)](https://www.linux.org/)

---

## Overview

LYAPUNOV is a Java-based distributed event reliability system designed to implement, inspect and verify reliable event delivery across PostgreSQL and Apache Kafka.

It focuses on problems that arise in asynchronous distributed systems: failed message delivery, duplicate processing, retry management, worker crashes, stale processing claims, event ordering and recovery.

The project combines a transactional outbox, background relay workers, a consumer-side inbox, a REST API, a command-line interface and deterministic fault-verification tooling.

Project status: Core reliability components, API implementations, CLI commands, worker monitoring infrastructure and deterministic fault-verification components are present in the repository. Full infrastructure-level crash-recovery validation and production hardening remain ongoing work.

Table of Contents

1. The Problem

2. What LYAPUNOV Does

3. System Architecture

4. Core Engineering Components

5. Reliability Mechanisms

6. Database Design

7. REST API

8. Command-Line Interface

9. Fault Injection and Verification

10. Monitoring and Observability

11. Technology Stack

12. Getting Started

13. Build and Test

14. Project Structure

15. Current Implementation Status

16. Engineering Roadmap

1. The Problem

Modern applications frequently communicate through asynchronous events.

For example, consider an e-commerce application:

A customer places an order.

The application saves the order in its database.

An event is published to Kafka.

Other services consume that event to process payments, update inventory or send notifications.

However, distributed systems introduce several failure scenarios.

Failure scenario

Potential consequence

Application crashes after a database transaction

An event may never be published

Message delivery fails

Downstream services may not receive an event

A message is delivered more than once

Duplicate processing

A worker crashes during processing

Events may remain temporarily unprocessed

A worker continues after losing its processing lease

Stale ownership and conflicting updates

Events are processed out of sequence

Incorrect business state

A consumer crashes before committing its offset

A message may be delivered again

These problems become more difficult as applications are distributed across multiple services.

LYAPUNOV explores how these reliability problems can be handled through durable event storage, controlled delivery, retry mechanisms, idempotent consumption and verification.

2. What LYAPUNOV Does

LYAPUNOV provides a reliability-oriented event processing pipeline.

Its main responsibilities are:

Persist events before attempting asynchronous delivery.

Relay pending events from PostgreSQL to Kafka.

Track event delivery and processing history.

Manage worker ownership through leases.

Recover events after failed delivery attempts.

Allocate sequence numbers for aggregate-level ordering.

Detect stale worker claims.

Support consumer-side duplicate detection.

Persist invalid consumer messages for investigation.

Expose operational information through APIs and CLI commands.

Export worker metrics for monitoring.

Verify missing, duplicate, unexpected and out-of-order events in deterministic experiments.

The system is designed around at-least-once delivery with idempotent consumer processing, rather than assuming that distributed message delivery happens exactly once.

3. System Architecture

High-Level Architecture

flowchart TD
    A[Application / Event Producer]
    B[REST API / Outbox Repository]
    C[(PostgreSQL)]
    D[Outbox Relay Worker]
    E[Apache Kafka]
    F[Kafka Consumer]
    G[Consumer Inbox Processor]
    H[(Consumer Database)]
    I[Dead Letter Storage]
    J[Event History]
    K[Worker Heartbeats]
    L[Prometheus]
    M[Grafana]
    N[CLI]
    O[Fault Verification Engine]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    G --> I

    D --> J
    D --> K
    C --> J

    K --> L
    L --> M

    N --> B
    N --> K
    O --> E
    O --> J

Event Processing Flow

Step 1 — Event creation

An application submits an event containing:

Aggregate type

Aggregate ID

Event type

JSON payload

The event is persisted in PostgreSQL.

Step 2 — Transactional outbox

The event is stored in the outbox before asynchronous publication.

This separates the application's database transaction from the eventual message delivery process.

Step 3 — Worker claims an event

A background relay worker claims eligible events from the outbox.

The claim contains ownership information and a time-limited lease.

Step 4 — Kafka publication

The worker publishes the event to the configured Kafka topic.

Step 5 — Delivery acknowledgement

After successful publication, the worker updates the corresponding outbox record.

If publication fails, the event is scheduled for another attempt according to its retry policy.

Step 6 — Consumer processing

The consumer receives the event and uses PostgreSQL-backed inbox processing to identify previously processed events.

Step 7 — Verification and monitoring

Delivery history, worker heartbeats, counters and verification reports help inspect system behaviour.

4. Core Engineering Components

4.1 Transactional Outbox

The transactional outbox is the foundation of LYAPUNOV.

Instead of publishing a message directly during a business transaction, the application first persists the event in PostgreSQL.

A separate worker is responsible for publishing pending events to Kafka.

Benefits:

Durable event storage.

Separation between database writes and message delivery.

Recovery after temporary broker failures.

Controlled retries.

Delivery history.

4.2 Background Relay Workers

LYAPUNOV includes a configurable background worker responsible for processing pending outbox events.

Worker responsibilities include:

Claiming eligible events.

Publishing messages to Kafka.

Recording successful deliveries.

Scheduling failed deliveries for retry.

Updating worker heartbeat information.

Recording stale claim observations.

Worker behaviour can be configured through environment variables.

4.3 Consumer Inbox

The consumer-side inbox provides durable deduplication.

It identifies an event using the combination of:

consumer_name + event_id

A database uniqueness constraint prevents the same logical consumer from registering the same event more than once.

The Kafka consumer also disables automatic offset commits and coordinates offset commits with successful inbox processing.

4.4 Event History

LYAPUNOV maintains event history records to track important processing actions.

This helps investigate:

Event lifecycle transitions.

Worker activity.

Delivery failures.

Retry behaviour.

Processing history.

4.5 Worker Heartbeats

Workers periodically report their operational state.

The heartbeat registry tracks information such as:

Worker ID.

Instance ID.

Running or stopped status.

Last heartbeat timestamp.

Last successful publication.

Published event count.

Failed event count.

Stale claim count.

Last reported error.

5. Reliability Mechanisms

The project implements several mechanisms intended to improve reliability in asynchronous event processing.

Mechanism

Purpose

Transactional outbox

Persist events before asynchronous delivery

Event sequence allocation

Maintain aggregate-level sequence information

Worker leases

Provide time-limited ownership of claimed events

Claim-token fencing

Prevent stale claims from incorrectly updating event state

Retry scheduling

Retry unsuccessful deliveries

Failure fingerprinting

Persist deterministic failure classification information

Consumer inbox

Detect duplicate event processing

Consumer dead letters

Persist messages that cannot be processed because of permanent metadata validation failures

Event history

Maintain a record of processing activity

Worker heartbeats

Track worker availability and activity

Delivery Semantics

LYAPUNOV uses an at-least-once delivery approach.

This means a message can be delivered again when a failure occurs before the system records the corresponding acknowledgement.

The consumer inbox provides a mechanism for identifying repeated events.

The goal is to make repeated delivery safe for consumers that use the inbox processing contract.

Important: At-least-once delivery and idempotent processing do not automatically guarantee exactly-once execution of arbitrary external business side effects.

Ordering

Events contain aggregate-level sequence numbers.

The outbox repository manages sequence allocation and worker-side claiming logic to support ordered event processing.

The verification component also checks sequence progression for individual aggregates.

End-to-end ordering guarantees across all broker retry and recovery scenarios remain an area of further validation.

6. Database Design

LYAPUNOV uses PostgreSQL for durable event state and operational metadata.

Main Tables

Table

Responsibility

outbox_events

Stores pending, claimed, published and dead-letter event records

event_history

Stores event lifecycle and processing history

worker_heartbeats

Stores worker identity, status and heartbeat counters

consumer_inbox

Stores consumer-side event deduplication records

consumer_dead_letters

Stores consumer messages that fail permanent metadata validation

The repository includes SQL schema definitions and database changes for the outbox, event history, worker heartbeats, consumer inbox and consumer dead-letter storage.

Important Database Concepts

UUID-based event identity.

Aggregate-level sequence numbers.

PostgreSQL JSONB payload storage.

Database uniqueness constraints.

Indexed event polling.

Time-based retry scheduling.

Claim ownership and lease expiry.

Durable consumer deduplication.

7. REST API

LYAPUNOV contains HTTP API implementations for health checks and reliability operations.

Health API

The health API exposes:

Method

Endpoint

Purpose

GET

/api/v1/health

Overall health information

GET

/api/v1/health/live

Liveness check

GET

/api/v1/health/ready

Readiness check

The health service evaluates configured health probes and returns structured JSON responses.

Reliability API

The reliability API implementation provides:

Method

Endpoint

Purpose

GET

/health

API and database health

POST

/api/v1/events

Create an event in the outbox

GET

/api/v1/events/dead

Retrieve dead-letter events

GET

/api/v1/workers

Retrieve registered worker information

Example Event Request

POST /api/v1/events
Content-Type: application/json

{
  "aggregateType": "ORDER",
  "aggregateId": "order-1001",
  "eventType": "ORDER_CREATED",
  "payload": {
    "customerId": "customer-101",
    "amount": 2500
  }
}

The API validates the request and persists the event through the outbox repository.

Runtime note: The Docker Compose stack currently starts the health API on port 8080. The separate reliability API implementation is available in the source code; its event and worker endpoints require that API server to be running.

8. Command-Line Interface

LYAPUNOV includes a unified command-line interface built using Picocli.

The CLI is intended to provide a convenient operational interface without requiring users to interact directly with database tables.

Available Commands

lyapunov
│
├── status
│
├── workers
│   └── list
│
└── events
    ├── create
    └── dead

Examples

Display help:

lyapunov --help

Check API status:

lyapunov status

List registered workers:

lyapunov workers list

Create an event:

lyapunov events create \
  --aggregate-type ORDER \
  --aggregate-id order-1001 \
  --event-type ORDER_CREATED \
  --payload '{"customerId":"customer-101","amount":2500}'

List dead-letter events:

lyapunov events dead --limit 50 --offset 0

Configure the API base URL:

lyapunov --api-url http://127.0.0.1:8081 status

Alternatively, configure:

LYAPUNOV_API_URL=http://127.0.0.1:8081

The CLI currently defaults to http://127.0.0.1:8081.

The API server it connects to must expose the corresponding reliability endpoints.

9. Fault Injection and Verification

A distributed system should not only implement reliability mechanisms; its behaviour should also be testable.

LYAPUNOV contains a deterministic fault-verification component.

Supported Simulated Faults

Fault

Behaviour

DROP

Removes an event from the observed stream

DUPLICATE

Inserts a repeated event

REORDER

Changes the relative order of adjacent events

Deterministic Experiments

Experiments accept a seed value.

Using the same input and seed makes the simulated fault reproducible.

For example, a DROP experiment can be repeated with the same seed to reproduce the same event removal.

Verification Metrics

The event verifier evaluates:

Expected event count.

Observed event count.

Missing event IDs.

Duplicate event IDs.

Unexpected event IDs.

Aggregate-level ordering violations.

Experiment Reports

The experiment runner supports structured JSON reports containing information such as:

Experiment type.

Random seed.

Source revision.

Requested event count.

Expected and observed counts.

Missing events.

Duplicate events.

Ordering violations.

Reliability result.

The repository also contains experiment replay, comparison and regression-gate components.

Scope clarification: The existing DROP, DUPLICATE and REORDER fault injector operates on event streams in the verification harness. It should not be confused with completed real infrastructure fault injection, such as terminating a running Kafka broker, interrupting network connectivity or crashing PostgreSQL.

Infrastructure-level crash-and-recovery experiments are part of the ongoing validation work.

10. Monitoring and Observability

LYAPUNOV includes a monitoring stack built around Prometheus and Grafana.

Components

Component

Purpose

Default Port

PostgreSQL

Durable event storage

5432

Apache Kafka

Event messaging

9092

Health API

Health and readiness information

8080

Prometheus

Metrics collection

9090

Grafana

Metrics visualization

3000

Node Exporter

Prometheus textfile metric exposure

9100

Worker Metrics

The worker metrics formatter exports Prometheus-compatible metrics, including:

lyapunov_worker_up
lyapunov_worker_stale
lyapunov_worker_published_total
lyapunov_worker_failed_total
lyapunov_worker_stale_claims_total
lyapunov_worker_last_seen_timestamp_seconds
lyapunov_worker_last_successful_publish_timestamp_seconds
lyapunov_worker_started_timestamp_seconds

These metrics help inspect worker availability, heartbeat freshness and publication activity.

11. Technology Stack

Technology

Usage

Java 21

Core application and reliability logic

Apache Kafka 3.7

Distributed event messaging

PostgreSQL 16

Durable event and consumer state

JDBC

Database interaction

HikariCP

Database connection pooling

Picocli

Command-line interface

Jackson

JSON serialization and deserialization

Maven

Build and dependency management

JUnit 5

Automated testing

Testcontainers

Container-based integration testing dependencies

Docker Compose

Local infrastructure orchestration

Prometheus

Metrics collection

Grafana

Monitoring dashboards

Node Exporter

Metrics exposure

12. Getting Started

Prerequisites

Install:

Java Development Kit 21

Docker Desktop or Docker Engine

Docker Compose

Git

1. Clone the Repository

git clone https://github.com/bagichethan-decode/LYAPUNOV.git

cd LYAPUNOV

2. Start the Infrastructure

docker compose up --build -d

This starts the configured local services, including:

PostgreSQL

Apache Kafka

Outbox relay worker

Health API

Worker metrics updater

Prometheus

Grafana

Node Exporter

3. Check Running Containers

docker compose ps

4. Inspect Application Health

curl http://localhost:8080/api/v1/health

Liveness:

curl http://localhost:8080/api/v1/health/live

Readiness:

curl http://localhost:8080/api/v1/health/ready

5. Access Monitoring

Prometheus:

http://localhost:9090

Grafana:

http://localhost:3000

The Compose configuration provides development defaults for Grafana credentials. Change these before exposing the environment beyond a trusted local machine.

6. Stop the Infrastructure

docker compose down

To remove the persistent Docker volumes as well:

docker compose down -v

Warning: Removing volumes deletes the persisted local database, Kafka and monitoring data.

13. Build and Test

LYAPUNOV uses Maven and Java 21.

Build and Run the Test Suite

Linux / macOS:

./mvnw clean verify

Windows:

.\mvnw.cmd clean verify

Package the Application

./mvnw clean package

Windows:

.\mvnw.cmd clean package

The Maven Shade configuration creates an executable, dependency-bundled CLI JAR.

The generated artifact follows this naming pattern:

target/lyapunov-0.1.0-SNAPSHOT-all.jar

Inspect CLI Help

java -jar target/lyapunov-0.1.0-SNAPSHOT-all.jar --help

Continuous Integration

The repository includes a GitHub Actions workflow that:

Checks out the repository.

Configures Java 21.

Enables Maven dependency caching.

Runs the Maven verification lifecycle.

Workflow:

.github/workflows/ci.yml

The live CI badge at the top of this README reflects the current workflow status.

14. Project Structure

LYAPUNOV/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── docker/
│   ├── grafana/
│   ├── prometheus/
│   ├── migrations/
│   └── init.sql
│
├── scripts/
│   ├── install-lyapunov.ps1
│   └── lyapunov.cmd
│
├── src/
│   ├── main/
│   │   ├── java/com/lyapunov/
│   │   │   ├── api/
│   │   │   ├── benchmark/
│   │   │   ├── cli/
│   │   │   ├── failure/
│   │   │   ├── health/
│   │   │   ├── inbox/
│   │   │   ├── metrics/
│   │   │   ├── model/
│   │   │   ├── repository/
│   │   │   ├── verifier/
│   │   │   └── worker/
│   │   │
│   │   └── resources/
│   │       └── db/migration/
│   │
│   └── test/
│       └── java/com/lyapunov/
│
├── docker-compose.yml
├── Dockerfile
├── mvnw
├── mvnw.cmd
└── pom.xml

15. Current Implementation Status

The following reflects the implementation present in the repository, not a claim that every component has passed a complete production-style end-to-end validation.

Component

Implementation status

PostgreSQL transactional outbox

Implemented

Event history

Implemented

Aggregate sequence allocation

Implemented

Worker claim and lease handling

Implemented

Claim-token fencing

Implemented

Retry scheduling

Implemented

Failure fingerprinting

Implemented

Kafka event publisher

Implemented

Consumer inbox

Implemented

Consumer deduplication

Implemented

Consumer dead-letter storage

Implemented

Worker heartbeat registry

Implemented

Health API

Implemented

Reliability REST API

Implemented

Unified Picocli CLI

Implemented

Worker metrics exporter

Implemented

Prometheus and Grafana configuration

Implemented

Deterministic DROP/DUPLICATE/REORDER experiments

Implemented

Event verification and experiment reports

Implemented

Experiment comparison and regression components

Implemented

Full infrastructure crash-recovery demonstration

Pending validation

End-to-end ordering under broker retry and recovery

Further validation required

Production security and deployment hardening

Pending

16. Engineering Roadmap

The next development priorities are focused on proving reliability, not simply adding more features.

Phase 1 — Verification and Stability

Resolve outstanding CI test failures.

Run the complete Maven verification suite.

Validate the API and CLI against the running infrastructure.

Verify database and Kafka integration.

Phase 2 — End-to-End Failure Demonstration

Generate a known set of events.

Record the expected event identities and sequence numbers.

Interrupt a running relay worker during processing.

Restart the worker.

Verify event recovery.

Measure missing events, duplicate observations and ordering violations.

Save the results as a reproducible experiment report.

Phase 3 — Reliability Validation

Test worker lease expiry and stale claim handling.

Validate aggregate ordering during retries.

Test consumer redelivery and inbox deduplication.

Investigate broker and database failure scenarios.

Add measured throughput and recovery benchmarks.

Phase 4 — Developer Experience

Improve installation and configuration documentation.

Expand CLI operational commands.

Add reproducible demonstrations.

Improve monitoring and operational documentation.

Phase 5 — Future Extensions

Potential future directions include:

Java SDK.

Additional developer integrations.

Advanced reliability experiments.

More extensive deployment and security support.

Design Philosophy

LYAPUNOV is built around a simple engineering principle:

Distributed systems should not merely attempt to deliver events. They should make failures observable, recovery controlled and reliability measurable.

The project explores practical distributed systems concepts through implementation, testing, fault verification and operational tooling.

Repository

GitHub: https://github.com/bagichethan-decode/LYAPUNOV

Primary language: Java

Build system: Maven

Project type: Distributed systems / Event-driven architecture / Reliability engineering

LYAPUNOV — Engineering reliable event delivery through controlled processing, recovery and verification.
