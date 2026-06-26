# Kafka Production Mastery - Complete Concept Guide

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

## Core Kafka Concepts Explained

### 1. Topics and Partitions

```
TOPIC: orders.created
┌─────────────────────────────────────────────────────┐
│  Partition 0: [msg0]─[msg1]─[msg2]─[msg3]          │
│  Partition 1: [msg0]─[msg1]─[msg2]                  │
│  Partition 2: [msg0]─[msg1]─[msg2]─[msg3]─[msg4]   │
│  ...                                                │
│  Partition 11: [msg0]─[msg1]                        │
└─────────────────────────────────────────────────────┘
         Each partition is an ordered, immutable log.
         Offsets are per-partition (not global).
```

**Key rules:**
- Messages within a partition are **strictly ordered**
- Messages across partitions have **no order guarantee**
- A partition belongs to **exactly one broker** (as leader) at a time
- Partitions can only be **increased**, never decreased

### 2. Replication

```
 orders.created, Partition 0
 ┌──────────────────────────────────┐
 │ Leader:   kafka1 (writes + reads)│
 │ Replica:  kafka2 (ISR)           │
 │ Replica:  kafka3 (ISR)           │
 └──────────────────────────────────┘

 When kafka1 crashes:
   kafka2 becomes new leader (auto leader election via ZooKeeper)
   NO data loss (kafka2 was ISR = had all committed messages)
```

**ISR (In-Sync Replica):** A follower that is fully caught up with the leader.
- `min.insync.replicas=2`: At least 2 replicas must acknowledge writes
- If ISR shrinks below `min.insync.replicas`: broker rejects writes → no data loss

### 3. Message Keys and Partitioning

```java
// How Kafka decides which partition to use:
partition = Math.abs(murmur2(key.getBytes())) % numPartitions;
```

- **Same key → same partition → guaranteed ordering**
- `key="ORD-123"` always goes to partition 7 (for 12 partitions)
- All events for `ORD-123`: CREATED, UPDATED, SHIPPED go to partition 7 in order
- **No key:** round-robin across all partitions (no ordering)

### 4. Consumer Groups

```
Topic: orders.created (12 partitions)
Consumer Group: inventory-service-group (3 instances)

Instance 1: handles Partitions [0, 1, 2, 3]
Instance 2: handles Partitions [4, 5, 6, 7]
Instance 3: handles Partitions [8, 9, 10, 11]

If Instance 2 crashes → rebalance:
Instance 1: [0,1,2,3,4,5]
Instance 3: [6,7,8,9,10,11]
```

**Rules:**
- Each partition consumed by **exactly one consumer** in a group
- Multiple groups each get **all messages independently**
- Adding consumers beyond partition count = idle consumers
- **Rebalance** = reassignment of partitions when group membership changes

### 5. Offset Management

```
Partition 0:
[msg@offset=0] [msg@offset=1] [msg@offset=2] [msg@offset=3] [msg@offset=4]
                                              ↑
                                    committed offset=2
                                    (consumer has processed up to here)
```

**Manual commit (our approach):**
```
1. Poll → get msgs at offsets 3, 4, 5
2. Process all three successfully
3. Commit offset 5 (mark as done)
4. If crash between step 2 and 3: re-process 3, 4, 5 on restart (at-least-once)
```

**Critical:** Never commit before processing completes!

### 6. Delivery Guarantees

| Guarantee | Config | Duplicate Risk | Loss Risk | Use Case |
|-----------|--------|----------------|-----------|----------|
| At Most Once | `acks=0`, no retry | None | High | Non-critical metrics |
| At Least Once | `acks=all`, retries>0 | Possible | None | Most business events |
| Exactly Once | `acks=all` + idempotence + transactions | None | None | Financial, inventory |

### 7. Idempotent Producer

```
Normal producer (without idempotence):
  Send msg → broker writes → ACK lost → retry → DUPLICATE!

Idempotent producer:
  Producer gets PID=42
  Send msg (PID=42, seq=1) → broker writes → ACK lost → retry
  Send msg (PID=42, seq=1) → broker sees duplicate! → DEDUPLICATES
```

Enable with: `enable.idempotence=true` (requires `acks=all`, `retries>0`, `max.in.flight <= 5`)

### 8. Transactions

```java
kafkaTemplate.executeInTransaction(ops -> {
    ops.send("orders.updated", key, orderEvent);    // Write 1
    ops.send("inventory.events", key, inventory);   // Write 2
    ops.send("notifications.send", key, notification); // Write 3
    return null; // All 3 commit ATOMICALLY
});
// If any op.send() throws → ALL 3 are ABORTED (invisible to consumers)
```

Consumers must use `isolation.level=read_committed` to only see committed data.

### 9. Log Compaction

```
Topic: orders.updated (cleanup.policy=compact)
Before compaction:
  [ORD-001:PENDING] [ORD-002:PENDING] [ORD-001:CONFIRMED] [ORD-002:SHIPPED] [ORD-001:DELIVERED]

After compaction (keep latest per key):
  [ORD-002:SHIPPED] [ORD-001:DELIVERED]
```

Use for topics that represent **current state** (like a database table).
Old historical values are discarded; latest value per key is retained forever.

### 10. Dead Letter Queue (DLQ)

```
orders.created ──▶ InventoryConsumer ──▶ Success → commit offset
                                    │
                                    └──▶ Failure → retry (1s, 2s, 4s, 8s)
                                                        │
                                                        └──▶ All retries exhausted
                                                                    │
                                                                    ▼
                                                             orders.dlq
                                                          (90 day retention)
                                                                    │
                                                             DlqConsumer
                                                          (saves to DB, alerts)
```

---

## Production Checklist

- [ ] `auto.create.topics.enable=false` on all brokers
- [ ] `unclean.leader.election.enable=false` on all brokers
- [ ] `min.insync.replicas=2` on all production topics
- [ ] `acks=all` on all producers
- [ ] `enable.idempotence=true` on all producers
- [ ] `enable.auto.commit=false` on all consumers
- [ ] Error handler with DLQ configured on all consumers
- [ ] Consumer lag alerting in Prometheus/Grafana
- [ ] Schema Registry with BACKWARD compatibility
- [ ] Topics explicitly created with correct configs
- [ ] JVM heap tuned (`-Xmx1G -Xms1G` for brokers)
- [ ] Log retention set per business requirement
- [ ] Monitoring dashboards for throughput, lag, errors

---

## Running the Project

```bash
# 1. Start Kafka cluster
chmod +x scripts/setup.sh && ./scripts/setup.sh

# 2. Build and run Spring Boot app
mvn spring-boot:run

# 3. Create an order (triggers ORDER_CREATED event)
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

# 5. Confirm an order (TRANSACTIONAL - writes 3 topics atomically)
curl -X POST http://localhost:8000/api/orders/ORD-XXXXXXXX/confirm

# 6. Check consumer lag
curl http://localhost:8000/api/kafka/admin/consumer-groups/inventory-service-group/offsets

# 7. View in Kafka UI
open http://localhost:8090

# 8. Run tests
mvn test
```

---

## File Structure

```
kafka-mastery/
├── docker-compose.yml              ← 3 Kafka brokers + ZooKeeper + Schema Registry + UI
├── pom.xml                         ← Maven dependencies (Spring Boot 3.2, Kafka, Avro)
├── .env                            ← Environment variables
├── schemas/
│   └── order_events.avsc           ← Avro schema for OrderEvent
├── src/main/java/com/kafkamastery/
│   ├── KafkaMasteryApplication.java ← Spring Boot entry point
│   ├── config/
│   │   ├── KafkaTopicConfig.java    ← Topic creation with all configs
│   │   ├── KafkaProducerConfig.java ← All producer configs explained
│   │   └── KafkaConsumerConfig.java ← All consumer configs + error handler + DLQ
│   ├── model/
│   │   ├── OrderEvent.java          ← Core domain object
│   │   ├── OrderItem.java           ← Order line item
│   │   ├── ShippingAddress.java     ← Delivery address
│   │   ├── EventType.java           ← Event type enum
│   │   └── OrderStatus.java         ← Order lifecycle states
│   ├── producer/
│   │   ├── OrderProducer.java       ← Async produce with headers, metrics, callbacks
│   │   └── TransactionalOrderProducer.java ← Atomic multi-topic writes
│   ├── consumer/
│   │   ├── InventoryConsumer.java   ← Batch consumer with idempotency check
│   │   ├── NotificationConsumer.java ← Single-record consumer, multiple topics
│   │   └── DlqConsumer.java         ← Dead letter queue processor
│   ├── service/
│   │   ├── OrderService.java        ← Business logic orchestration
│   │   └── OrderController.java     ← REST API
│   └── admin/
│       └── KafkaClusterAdmin.java   ← Runtime cluster management REST API
├── src/main/resources/
│   └── application.yml              ← All Spring Kafka configs explained
├── src/test/
│   └── KafkaIntegrationTest.java    ← EmbeddedKafka integration tests
├── monitoring/
│   └── prometheus.yml               ← Prometheus scrape config + key metrics guide
└── scripts/
    ├── setup.sh                     ← Start everything
    └── kafka-commands.sh            ← Essential Kafka CLI commands reference
```
