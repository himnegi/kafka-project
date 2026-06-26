# Kafka Production Mastery

A production-grade Kafka project built with **Java 8 + Spring Boot 2.7.18 + Gradle**.
Every config, every annotation, every line is explained.

**Use case:** E-Commerce Order Processing Platform — orders flow through Kafka to inventory, notification, and analytics services.

---

## Tech Stack

| Technology | Version | Reason |
|------------|---------|--------|
| Java | 8 | Matches installed JDK |
| Spring Boot | 2.7.18 | Last release supporting Java 8 (3.x requires Java 17+) |
| Build Tool | Gradle 4.10.2 | Java 8-era wrapper for legacy deploy targets |
| Spring Kafka | 2.9.x | Managed by Spring Boot 2.7.x BOM |
| Confluent Platform | 7.5.0 | Kafka 3.5.x compatible |
| Avro | 1.11.3 | Binary serialization with Schema Registry |
| Micrometer + Prometheus | Latest | Metrics and monitoring |

---

## Why Gradle over Maven

| | Maven | Gradle |
|--|-------|--------|
| Build speed | Rebuilds everything | Incremental — only rebuilds changed files |
| Build cache | No built-in | Yes — skips tasks if inputs unchanged |
| Parallel execution | Limited | Built-in `--parallel` flag |
| Script language | XML (no logic) | Groovy/Kotlin (real code — loops, conditions, functions) |
| Flexibility | Rigid lifecycle | Any task graph you want |
| Multi-module | Verbose parent POMs | Clean `settings.gradle` + `subprojects {}` |

**Speed difference in practice:**
- Maven clean build: ~45 seconds
- Gradle with build cache (no changes): ~3 seconds

---

## Java 8 vs Java 9+ — What Changed in This Project

| Java 9+ Feature | Java 8 Fix Used |
|-----------------|----------------|
| `var` keyword | Explicit type declarations |
| `Map.of()` | `new HashMap<>()` + explicit `put()` |
| `List.of()` | `Arrays.asList()` |
| `instanceof` pattern matching | Two-step: check then cast |
| `jakarta.validation.*` (Spring Boot 3) | `javax.validation.*` (Spring Boot 2.7.x) |
| `CompletableFuture` from `KafkaTemplate` | Manually wrapped `ListenableFuture` → `CompletableFuture` |

---

## What Was Created — 29 Files

### Infrastructure

| File | What You Learn |
|------|---------------|
| `docker-compose.yml` | 3 Kafka brokers + ZooKeeper + Schema Registry + Kafka UI + Prometheus + Grafana. Every config explained (why 3 brokers, what ZooKeeper does, what ISR means) |
| `.env` | Externalized config (12-factor app) |
| `schemas/order_events.avsc` | Avro schema — why binary > JSON, schema evolution, backward compatibility |

### Gradle Build

| File | What You Learn |
|------|---------------|
| `build.gradle` | Every dependency explained — plugins, repositories (Confluent), Avro code generation, Java version, test config |
| `settings.gradle` | Root project name, how multi-module projects work |
| `gradle/wrapper/gradle-wrapper.properties` | What the Gradle wrapper is, why it exists, how it locks the version |

### Spring Boot App

| File | What You Learn |
|------|---------------|
| `application.yml` | Every single Spring Kafka config with reason — `acks=all`, `enable.auto.commit=false`, `isolation.level=read_committed`, fetch tuning, Spring Boot 2.x vs 3.x differences |
| `KafkaMasteryApplication.java` | What `@SpringBootApplication` actually does (3 annotations in 1) |

### Configuration

| File | What You Learn |
|------|---------------|
| `KafkaTopicConfig.java` | Topic creation with every config — partitions (why 12?), retention, compaction, min.insync.replicas, cleanup policy. Each topic has different strategy with explanation |
| `KafkaProducerConfig.java` | Full producer config — acks, idempotence, retries, batching (how it works internally), linger.ms, compression, delivery guarantees, Java 8 ListenableFuture wrapping |
| `KafkaConsumerConfig.java` | Full consumer config — consumer groups, manual commit (why critical), poll tuning, session timeout, rebalancing, error handler with exponential backoff + DLQ |

### Business Logic

| File | What You Learn |
|------|---------------|
| `OrderProducer.java` | Async produce with callbacks (Java 8 style), Kafka headers for tracing, partition selection by key, synchronous produce (when to use), metrics |
| `TransactionalOrderProducer.java` | Full Kafka transactions — how exactly-once works, zombie fencing, `executeInTransaction()`, what happens on crash/abort |
| `InventoryConsumer.java` | Batch consumer, idempotency pattern (duplicate detection), partition-specific listening, manual offset commit timing |
| `NotificationConsumer.java` | Single-record consumer, multiple topics, commit-before-vs-after tradeoff, reading headers, Java 8 instanceof casting |
| `DlqConsumer.java` | DLQ processing — extracting failure headers, DB storage, alerting, retryable vs non-retryable, why always acknowledge |
| `KafkaClusterAdmin.java` | Runtime admin REST API — list topics, consumer lag calculation, broker info |

### Service Layer

| File | What You Learn |
|------|---------------|
| `OrderService.java` | Orchestration layer — when to use standard vs transactional producer |
| `OrderController.java` | REST API — javax.validation, Java 8 HashMap instead of Map.of(), Arrays.asList() |

### Testing and Ops

| File | What You Learn |
|------|---------------|
| `KafkaIntegrationTest.java` | `@EmbeddedKafka` (no Docker for tests), `Awaitility` for async assertions |
| `scripts/setup.sh` | Start full cluster, create all topics with correct configs |
| `scripts/kafka-commands.sh` | 30+ essential CLI commands — consume, produce, check lag, reset offsets, performance tests |
| `KAFKA-CONCEPTS.md` | Visual diagrams of every concept + production checklist |
| `interview-questions.md` | All senior Kafka interview questions — core concepts, configs, diagnostics |

---

## Project Architecture

```
                         REST API (POST /api/orders)
                                    │
                                    ▼
                          ┌─────────────────┐
                          │  OrderService   │
                          └────────┬────────┘
                                   │
                    ┌──────────────┼──────────────┐
                    ▼              ▼               ▼
           OrderProducer    TransactionalProducer  AdminClient
                    │              │
                    └──────┬───────┘
                           │
             ┌─────────────▼──────────────┐
             │      KAFKA CLUSTER          │
             │  kafka1:9092 (Leader)       │
             │  kafka2:9093 (Follower)     │
             │  kafka3:9094 (Follower)     │
             └─────┬──────────────┬────────┘
                   │              │
          orders.created    orders.updated
                   │              │
       ┌───────────┤              │
       ▼           ▼              ▼
 InventoryConsumer NotificationConsumer AnalyticsConsumer
       │           │
       ▼           ▼
 DLQ Consumer (orders.dlq) ← failed messages
```

---

## Services

| Service | URL |
|---------|-----|
| Kafka Broker 1 | `localhost:9092` |
| Kafka Broker 2 | `localhost:9093` |
| Kafka Broker 3 | `localhost:9094` |
| Schema Registry | `http://localhost:8081` |
| Kafka UI | `http://localhost:8090` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` (admin/admin) |
| Spring Boot App | `http://localhost:8000` |

---

## Topics

| Topic | Partitions | Retention | Policy | Purpose |
|-------|-----------|-----------|--------|---------|
| `orders.created` | 12 | 7 days | delete | Every new order |
| `orders.updated` | 12 | 30 days | compact + delete | Order status changes |
| `orders.failed` | 6 | 30 days | delete | Failed orders |
| `orders.dlq` | 3 | 90 days | delete | Dead letter queue |
| `notifications.send` | 6 | 24 hours | delete | Email/SMS/push |
| `inventory.events` | 6 | forever | compact | Current stock levels |

---

## How to Run

```bash
# 1. Start Kafka cluster (ZooKeeper + 3 brokers + Schema Registry + UI)
chmod +x scripts/setup.sh && ./scripts/setup.sh

# 2. Build and run the Spring Boot app
./gradlew bootRun

# 3. Create a single order
curl -X POST http://localhost:8000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "customerEmail": "user@example.com",
    "items": [{"productId":"P1","productName":"Laptop","quantity":1,"unitPrice":999,"totalPrice":999}],
    "shippingAddress": {"street":"123 Main St","city":"Mumbai","state":"MH","country":"India","postalCode":"400001"}
  }'

# 4. Send 100 test orders (load test)
curl -X POST "http://localhost:8000/api/orders/test-batch?count=100"

# 5. Confirm an order (TRANSACTIONAL — writes 3 topics atomically)
curl -X POST http://localhost:8000/api/orders/ORD-XXXXXXXX/confirm

# 6. Check consumer lag
curl http://localhost:8000/api/kafka/admin/consumer-groups/inventory-service-group/offsets

# 7. View messages live in Kafka UI
open http://localhost:8090

# 8. Run integration tests (uses EmbeddedKafka — no Docker needed)
./gradlew test

# 9. Build executable JAR
./gradlew bootJar
# Output: build/libs/kafka-mastery-1.0.0.jar

# 10. See all available Gradle tasks
./gradlew tasks
```

---

## Key Kafka Configs Used

### Producer
| Config | Value | Why |
|--------|-------|-----|
| `acks` | `all` | All ISR replicas must acknowledge — no data loss |
| `enable.idempotence` | `true` | Deduplicates retries — no duplicate messages |
| `retries` | `MAX_INT` | Retry forever within `delivery.timeout.ms` |
| `linger.ms` | `10` | Wait 10ms to fill batches — better throughput |
| `batch.size` | `65536` | 64KB batches — fewer network requests |
| `compression.type` | `lz4` | ~60% smaller messages on the wire |
| `delivery.timeout.ms` | `120000` | 2-minute total budget per message |

### Consumer
| Config | Value | Why |
|--------|-------|-----|
| `enable.auto.commit` | `false` | Manual commit — no message loss on crash |
| `auto.offset.reset` | `earliest` | Process historical messages on new deployment |
| `max.poll.records` | `100` | 100 messages per batch |
| `isolation.level` | `read_committed` | Only see committed transaction data |
| `session.timeout.ms` | `10000` | Detect dead consumers in 10 seconds |
| `max.poll.interval.ms` | `300000` | 5 minutes max to process a batch |

### Broker (docker-compose.yml)
| Config | Value | Why |
|--------|-------|-----|
| `min.insync.replicas` | `2` | At least 2 replicas must be in sync |
| `unclean.leader.election` | `false` | Never elect out-of-sync replica as leader |
| `auto.create.topics.enable` | `false` | Topics created explicitly with correct configs |
| `default.replication.factor` | `3` | 3 copies of every partition |
| `group.initial.rebalance.delay` | `3000ms` | Wait 3s for all consumers to join before rebalancing |

---

## Delivery Guarantees

| Guarantee | Config | Risk | Use Case |
|-----------|--------|------|----------|
| At Most Once | `acks=0`, no retry | Message loss | Metrics, telemetry |
| At Least Once | `acks=all`, retries>0 | Duplicates (handle in consumer) | Most business events |
| Exactly Once | `acks=all` + idempotence + transactions | None | Financial, inventory |

---

## Production Checklist

- [ ] `auto.create.topics.enable=false` on all brokers
- [ ] `unclean.leader.election.enable=false` on all brokers
- [ ] `min.insync.replicas=2` on all production topics
- [ ] `acks=all` on all producers
- [ ] `enable.idempotence=true` on all producers
- [ ] `enable.auto.commit=false` on all consumers
- [ ] Error handler with exponential backoff + DLQ on all consumers
- [ ] Consumer lag alerting configured in Prometheus/Grafana
- [ ] Schema Registry with BACKWARD compatibility enforced
- [ ] Topics explicitly created with correct retention and cleanup policy
- [ ] JVM heap pinned (`-Xmx1G -Xms1G`) to avoid GC-caused rebalances
- [ ] Idempotency check in consumers (deduplication by eventId)
