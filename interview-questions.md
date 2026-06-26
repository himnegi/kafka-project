# Kafka Interview Questions — Senior Developer

---

## Core Concepts

**Q: What is the difference between a topic, partition, and offset?**
- Topic = category/feed name (like a table)
- Partition = ordered, immutable log within a topic (enables parallelism)
- Offset = unique sequential ID of a message within a partition (like a cursor)

**Q: Why can partitions only be increased, never decreased?**
Because decreasing would require redistributing existing messages. Kafka's append-only log has no mechanism to merge partitions. This is a one-way door — plan partition count carefully upfront.

**Q: What happens when a broker goes down?**
- ZooKeeper detects the failure (session timeout)
- Controller broker triggers leader election for affected partitions
- One of the ISR replicas becomes the new leader
- Producers/consumers reconnect to the new leader via metadata refresh
- If no ISR replica available and `unclean.leader.election=false` → topic becomes unavailable (no data loss)

---

## Replication and Durability

**Q: What is ISR and why does it matter?**
In-Sync Replica = a follower that is fully caught up with the leader (within `replica.lag.time.max.ms`).

`min.insync.replicas=2` means at least 2 ISR must acknowledge a write. If ISR shrinks to 1 and `min.isr=2`, the broker rejects writes with `NotEnoughReplicasException`. This is the correct behavior — it prevents data loss.

**Q: What is the difference between `replication.factor` and `min.insync.replicas`?**
- `replication.factor=3`: How many copies exist (1 leader + 2 followers)
- `min.insync.replicas=2`: Minimum that must be alive and caught up for writes to succeed
- You can survive 1 broker failure without data loss because 2 copies still exist

**Q: What is unclean leader election? When would you enable it?**
Allows an out-of-sync replica to become leader when no ISR is available.
- `false` (default, recommended): Partition is unavailable until an ISR replica recovers. No data loss.
- `true`: Partition recovers immediately but you may lose messages that were only on the dead leader.

Enable only for use cases where availability beats consistency (e.g., log aggregation where losing a few log lines is acceptable).

**Q: What is the difference between `acks=1` and `acks=all`?**
- `acks=1`: Only the leader acknowledges. If leader crashes before replicating → **data loss**
- `acks=all` (`-1`): All ISR replicas acknowledge. Even if the leader immediately crashes, the data is safe on followers.

Production rule: always `acks=all`.

---

## Producers

**Q: How does idempotent producer work? What problem does it solve?**
Without idempotence: producer retries a failed send → broker writes it twice → **duplicate**.

With `enable.idempotence=true`:
- Broker assigns a unique **Producer ID (PID)**
- Every message gets a **sequence number** (per partition, monotonically increasing)
- On retry, broker sees same PID + sequence → deduplicates silently
- Exactly-once write to a single partition

**Q: What is the difference between idempotence and transactions?**
- Idempotence: exactly-once to **one partition**
- Transactions: atomic writes across **multiple partitions/topics** — all commit or all abort
- Transactions require `transactional.id` and consumers with `isolation.level=read_committed`

**Q: Explain `linger.ms` and `batch.size`. How do they interact?**
A batch is sent when EITHER condition is met first:
- `batch.size` bytes accumulated → send immediately (don't wait)
- `linger.ms` milliseconds elapsed → send whatever is buffered

`linger.ms=0` = lowest latency (no batching). `linger.ms=50` = high throughput (larger batches).

**Q: What happens when `buffer.memory` is full?**
`produce()` blocks for `max.block.ms`. After that, it throws `BufferError`. This is back-pressure — it means your producer is faster than the I/O thread can flush to brokers. Solutions: increase `buffer.memory`, increase broker throughput, or reduce produce rate.

**Q: What is zombie fencing in Kafka transactions?**
When a transactional producer crashes and restarts with the same `transactional.id`, Kafka gives the new instance a higher **epoch number** and invalidates the old one. If the old instance (zombie) tries to write, the broker rejects it with `ProducerFencedException`. Prevents two producer instances from writing conflicting data.

---

## Consumers

**Q: Why is `enable.auto.commit=false` critical for production?**
Auto-commit fires every `auto.commit.interval.ms` (default 5s) regardless of processing state.

Failure scenario:
1. Consumer polls 100 messages
2. Auto-commit fires at 5s, commits offset for all 100
3. Consumer crashes at message 50
4. On restart: resumes from message 101 — **messages 51–100 are permanently skipped**

With manual commit: commit only after full processing. Crash at 50 → restart from 1 → process 1–100 again (duplicates, handled by idempotency).

**Q: What is a rebalance? What triggers it? Why is it expensive?**
Rebalance = redistribution of partitions among consumer group members.

Triggers:
- Consumer joins or leaves the group
- Consumer crashes (session timeout)
- Topic partitions added
- Consumer exceeds `max.poll.interval.ms` (too slow to process)

Cost: During rebalance, ALL consumers in the group stop processing (stop-the-world). Can take seconds to minutes. Mitigate with:
- **Static membership** (`group.instance.id`) — rejoining consumer gets same partitions
- **Incremental cooperative rebalancing** — only reassigns affected partitions, others keep processing

**Q: What is the difference between `session.timeout.ms` and `max.poll.interval.ms`?**
- `session.timeout.ms`: Time before broker declares consumer dead if no heartbeat received. Heartbeats are sent by a **background thread** — independent of your processing.
- `max.poll.interval.ms`: Max time between two `poll()` calls. If your processing takes too long, this triggers a rebalance even if heartbeats are fine.

Common bug: setting `max.poll.records=1000` but processing takes 10 minutes → exceeds `max.poll.interval.ms` (default 5 min) → unnecessary rebalance.

**Q: What happens if you have more consumers in a group than partitions?**
Extra consumers are idle — they receive no partitions. Partition count is the ceiling for consumer group parallelism. This is why partition count matters so much at topic creation time.

**Q: How do you handle poison pill messages (messages that always fail)?**
Without handling: the message blocks all subsequent messages in that partition forever (consumer keeps retrying).

Solution: Dead Letter Queue (DLQ)
1. Retry with exponential backoff (1s, 2s, 4s, 8s...)
2. After N retries exhausted: publish to DLQ topic with failure metadata
3. Commit the offset — processing continues
4. DLQ consumer processes failures separately (alert, save to DB, manual review)

---

## Ordering and Partitioning

**Q: How does Kafka guarantee message ordering?**
Within a single partition: messages are **strictly ordered** by offset.
Across partitions: **no ordering guarantee**.

To guarantee ordering for an entity (e.g., all events for order ORD-123):
- Use the entity ID as the message key
- Kafka hashes the key → always routes to the same partition
- All ORDER_CREATED, ORDER_UPDATED, ORDER_SHIPPED for ORD-123 land in the same partition in order

**Q: You need to preserve order but also increase throughput. How?**
- You cannot increase parallelism beyond partition count while maintaining per-key ordering
- Instead: increase partition count at topic creation (one-time decision)
- Each partition handles a subset of keys, maintains ordering within that subset
- This is why 12/24/48 partitions are common — divisible by many consumer counts

**Q: What is the difference between `cleanup.policy=delete` and `cleanup.policy=compact`?**
- `delete`: Remove old segments when `retention.ms` or `retention.bytes` is exceeded. Messages are gone.
- `compact`: Keep only the **latest message per key**. Old values for the same key are removed. Retention is indefinite unless combined with `delete`.
- `compact,delete`: Compact (keep latest per key) AND delete records older than `retention.ms`.

Use compact for topics representing current state (like a database changelog).

---

## Schema Registry

**Q: What is Schema Registry and why is it needed?**
Without it: producer changes a field name → all consumers break immediately with deserialization errors.

Schema Registry:
1. Stores schemas (Avro/Protobuf/JSON Schema) with version history
2. Enforces compatibility rules before a new schema version is allowed
3. Producer serializer registers schema, prepends 5-byte schema ID to each message
4. Consumer deserializer reads schema ID, fetches schema, deserializes correctly

**Q: What are the Schema Registry compatibility modes?**

| Mode | Rule | Use Case |
|------|------|----------|
| `BACKWARD` | New schema can read data written by old schema | Add optional fields with defaults |
| `FORWARD` | Old schema can read data written by new schema | Remove optional fields |
| `FULL` | Both backward and forward | Safest, most restrictive |
| `NONE` | No check | Never use in production |

**Q: Can you add a required field to an Avro schema in production?**
No. Adding a required field (no default) breaks backward compatibility — old messages don't have it.

Correct approach: add the field with a default value → backward compatible → old consumers still work.

---

## Kafka vs Traditional Message Queue

**Q: What is the difference between Kafka and a traditional message queue (RabbitMQ, SQS)?**

| | Kafka | Traditional MQ |
|--|-------|----------------|
| Storage | Messages persisted on disk for retention period | Deleted after consumption |
| Consumers | Multiple independent consumer groups, each gets all messages | One consumer gets each message |
| Replay | Can replay from any offset | Not possible after consumption |
| Ordering | Guaranteed within partition | Usually FIFO per queue |
| Throughput | Millions/sec (sequential disk I/O) | Thousands/sec |
| Use case | Event streaming, audit log, event sourcing | Task queues, RPC |

**Q: Explain the read-process-write pattern with exactly-once semantics.**
```
Consumer reads from input-topic
   → Processes (transforms/aggregates)
   → Writes result to output-topic
   → Commits offset for input-topic
```
All three steps must be atomic. Use:
- Transactional producer (`transactional.id`)
- `sendOffsetsToTransaction()` to include the consumer offset commit inside the transaction
- `isolation.level=read_committed` on downstream consumers

**Q: What causes high consumer lag and how do you fix it?**

Causes:
- Consumer processing is slower than producer rate
- Too few consumers (fewer than partitions)
- GC pauses causing consumer to exceed `session.timeout.ms` → rebalance → pause
- Expensive downstream calls (DB, external APIs) slowing processing

Fixes:
- Add more consumer instances (up to partition count)
- Optimize processing logic (batch DB writes, async external calls)
- Increase `max.poll.records` and process in bulk
- Tune JVM GC to reduce pause times

**Q: How do you monitor Kafka in production? What are the key metrics?**

| Metric | Alert Threshold | Meaning |
|--------|-----------------|---------|
| `kafka_consumer_records_lag_max` | > 10000 for 5min | Consumer falling behind |
| `kafka_producer_record_error_total` | > 0 | Send failures |
| Under-replicated partitions | > 0 | Replica is behind |
| Active controller count | != 1 | Split-brain or no leader |
| `kafka_consumer_assigned_partitions` | = 0 | Consumer not assigned (rebalancing?) |
| JVM GC pause time | > 1s | Risk of session timeout |

---

## Config-Specific Questions

### Broker Configs

**Q: What is the difference between `log.retention.ms` and `log.retention.bytes`? Which wins?**
- `log.retention.ms`: delete segments older than this time
- `log.retention.bytes`: delete segments when total size exceeds this per partition
- **Whichever is hit first wins.** If you set both, the more aggressive one triggers deletion.
- `-1` on either = that check is disabled

**Q: What does `log.segment.bytes` do? Why does it matter?**
Kafka writes to an **active segment file**. When it reaches `log.segment.bytes` (default 1GB), it rolls to a new segment.

Why it matters:
- Retention and compaction only run on **closed segments** (not the active one)
- Very large segments = retention is delayed (a 10GB segment might hold 30 days of data and never roll)
- Very small segments = too many files, high overhead
- Set `log.segment.ms` to force rolling even if size isn't reached (e.g., every 24 hours)

**Q: What is `log.flush.interval.messages` and should you set it?**
Forces Kafka to `fsync()` to disk after N messages. By default it is **disabled** — Kafka relies on OS page cache and replication for durability instead.

Do not set it in production. `fsync()` is extremely slow. Kafka's durability model is:
- Replication to ISR = data is safe (even if OS buffers haven't flushed)
- If a broker crashes: OS page cache is lost but the replica on another broker has it

**Q: What does `num.recovery.threads.per.data.dir` do?**
When a broker restarts after a crash, it validates each log segment. More threads = faster recovery = faster broker restart.
Set to the number of disks or CPU cores available. Default is 1 (very slow for large brokers).

**Q: What is `auto.create.topics.enable` and why must it be `false` in production?**
If `true`, any producer or consumer referencing a non-existent topic automatically creates it with default configs:
- Default replication factor (usually 1) — no redundancy
- Default partition count — probably wrong
- Default retention — probably wrong

In production: always `false`. Topics must be created explicitly with the right configs. Accidental topic creation from a typo in topic name is a common production incident.

**Q: What is `delete.topic.enable`? Default?**
Default is `true`. If `false`, `kafka-topics --delete` marks the topic for deletion but never actually deletes it.

Leave it `true` in production but restrict who can delete topics via ACLs.

---

### Producer Configs

**Q: What is `delivery.timeout.ms` vs `request.timeout.ms` vs `retries`? How do they interact?**

```
delivery.timeout.ms = total time budget for ONE message (including all retries)
request.timeout.ms  = timeout for a SINGLE broker request attempt
retries             = max number of retry attempts

Flow:
  attempt 1 → waits request.timeout.ms → fails → retry.backoff.ms wait
  attempt 2 → waits request.timeout.ms → fails → retry.backoff.ms wait
  ...
  if total time > delivery.timeout.ms → fail permanently (TimeoutException)
  if attempts > retries → fail permanently
```

Practical rule: Set `retries=MAX_INT` and control behavior entirely via `delivery.timeout.ms`.

**Q: What is `max.block.ms`?**
How long `producer.send()` blocks when the internal buffer (`buffer.memory`) is full.

- Buffer full = producer is faster than the I/O thread (or broker is slow)
- After `max.block.ms`: throws `TimeoutException` — the message is dropped
- This is intentional back-pressure. If you never want to drop, increase `buffer.memory` or slow the producer.

**Q: What is `max.in.flight.requests.per.connection` and what is the risk of setting it high?**
Number of unacknowledged requests per broker connection simultaneously.

Without idempotence:
- `max.in.flight=5`, batch1 fails and retries, batch2 succeeds first → **out-of-order delivery**
- If ordering matters: set to `1` (kills throughput) OR enable idempotence

With idempotence (`enable.idempotence=true`):
- Kafka uses sequence numbers to reorder correctly even with up to 5 in-flight
- Max allowed is 5 when idempotence is on (Kafka enforces this)

**Q: What does `enable.idempotence=true` automatically change?**
Setting `enable.idempotence=true` automatically enforces:
- `acks=all` (overrides if you set `acks=1`)
- `retries > 0` (sets to `MAX_INT` if 0)
- `max.in.flight.requests.per.connection <= 5`

If you manually set any of these to an incompatible value, Kafka throws a `ConfigException` at startup.

**Q: What is `linger.ms=0` vs `linger.ms=5`? Which should you use when?**

`linger.ms=0`:
- Send immediately on each `produce()` call
- Lowest latency, smallest batches, most network requests
- Use for: payment processing, user-facing interactive actions

`linger.ms=5-50`:
- Wait up to N ms for more messages to accumulate
- Higher throughput, slightly higher latency
- Use for: order processing, log ingestion, analytics pipelines

**Q: When would you use `compression.type=none`?**
- On the DLQ topic — uncompressed is easier to manually inspect
- When messages are already compressed (images, encrypted payloads) — compressing again wastes CPU with no benefit
- When CPU is the bottleneck and latency is critical (rare)

Otherwise always use `lz4` (best balance) or `zstd` (best ratio).

**Q: What is `partitioner.class` and when would you customize it?**
Default partitioner: `murmur2(key) % numPartitions`

Custom partitioner use cases:
- **Geographic routing**: all EU orders to partitions 0–5, US to 6–11
- **Priority partitions**: VIP customers always to partition 0
- **Hot key mitigation**: one customer sending 80% of traffic — spread their messages across multiple partitions with a suffix

```java
public int partition(String topic, Object key, ...) {
    if (key.toString().startsWith("VIP-")) return 0;
    return Math.abs(key.hashCode()) % numPartitions;
}
```

**Q: What happens if a producer sets `acks=all` but the broker has only 1 ISR (below `min.insync.replicas`)?**
The broker rejects the write with `NotEnoughReplicasException`. The producer retries. If this persists beyond `delivery.timeout.ms`, the message fails permanently.

This is the correct behavior — it protects data. The alternative (accepting the write) would mean data could be lost if that 1 broker dies.

---

### Consumer Configs

**Q: What is the difference between `fetch.min.bytes`, `fetch.max.wait.ms`, and `fetch.max.bytes`?**

```
fetch.min.bytes=1:
  Broker waits until at least 1 byte is available, then returns.
  Set higher (e.g., 64KB) to reduce fetch requests (better throughput).

fetch.max.wait.ms=500:
  If fetch.min.bytes not satisfied, wait up to 500ms then return anyway.
  Prevents consumer from blocking forever on low-traffic topics.

fetch.max.bytes=52428800 (50MB):
  Max total bytes returned in one fetch response across all partitions.
  Limits memory usage of a single fetch.
```

**Q: What is `max.partition.fetch.bytes`?**
Max bytes fetched per partition in a single request. Different from `fetch.max.bytes` which is the total across all partitions.

If a consumer is assigned 12 partitions and `max.partition.fetch.bytes=1MB`:
- Up to 12MB per fetch in theory
- But bounded by `fetch.max.bytes` overall

**Q: What does `auto.offset.reset=earliest` vs `latest` vs `none` do?**
Only applies when there is no committed offset for this group (first run, or offsets expired):

- `earliest`: start from the very first message in the topic
- `latest`: start from now, skip all existing messages
- `none`: throw `NoOffsetForPartitionException` — forces you to handle it explicitly

Common mistake: deploying a new service with `latest` → misses all orders that came in before the service started.

**Q: What is `isolation.level` and when does it matter?**
Only relevant when consuming from a topic written to by a transactional producer.

- `read_uncommitted` (default): see all messages including in-progress and aborted transactions
- `read_committed`: only see messages from committed transactions

If you use `read_uncommitted` with transactional producers:
- You may read messages from aborted transactions (data that was rolled back)
- This breaks the atomicity guarantee

Always use `read_committed` when the producer uses transactions.

**Q: What is `heartbeat.interval.ms` and how is it different from `session.timeout.ms`?**

```
Heartbeat thread (background):
  Sends heartbeats every heartbeat.interval.ms (default 3s)
  Independent of your processing code

Session timeout (broker side):
  If no heartbeat received in session.timeout.ms (default 10s)
  → broker declares consumer dead → rebalance

Rule: heartbeat.interval.ms < session.timeout.ms / 3
      3000ms < 10000ms / 3 = 3333ms  ✓
```

A long GC pause can stop the heartbeat thread → session timeout → rebalance even though the consumer is technically alive. This is a common production issue.

**Q: What is `group.instance.id` and what does static membership solve?**
Without static membership: every consumer restart causes a full rebalance (stop-the-world for the group).

With `group.instance.id`:
- Consumer gets a persistent identity
- On restart: broker recognizes the same ID, reassigns the same partitions without rebalance
- No processing pause during rolling deployments

Use it in Kubernetes: set `group.instance.id=${POD_NAME}`. Each pod gets a stable identity across restarts.

**Q: What is `session.timeout.ms` minimum and maximum?**
Bounded by broker config `group.min.session.timeout.ms` (default 6s) and `group.max.session.timeout.ms` (default 30 minutes).

Setting too low = frequent false-positive rebalances (GC pauses, minor hiccups)
Setting too high = slow failure detection (dead consumer holds partitions for a long time before rebalance)

---

### Topic-Level Configs

**Q: What is `min.insync.replicas` and where should it be set?**
Minimum number of ISR replicas that must acknowledge a write (when producer uses `acks=all`).

It must be set both on the broker (default) and per topic because:
- Broker default applies to all auto-created topics
- Per-topic config overrides for explicitly managed topics

Golden rule:
```
replication.factor = 3
min.insync.replicas = 2
→ tolerates 1 broker failure with no data loss and no write failure
```

If you set `min.insync.replicas = replication.factor`:
- Absolute safety but zero fault tolerance — any broker failure blocks writes

**Q: What is `message.timestamp.type` and what are the two options?**
- `CreateTime` (default): timestamp set by the producer when the message was created
- `LogAppendTime`: timestamp set by the broker when the message is written to the log (overrides producer timestamp)

Use `LogAppendTime` when:
- You don't trust producer clocks (clock drift between services)
- You need monotonically increasing timestamps per partition
- Time-based retention must be accurate regardless of when the producer ran

**Q: What is the difference between `retention.ms=-1` and `retention.bytes=-1`?**
- `retention.ms=-1`: never delete based on time (infinite time retention)
- `retention.bytes=-1`: never delete based on size (infinite size retention)

Setting both to `-1` = messages are kept forever (use only for compacted topics or audit logs with external archiving).

**Q: What is `segment.ms` and why would you lower it?**
Forces a new log segment to be created even if `segment.bytes` is not reached.

Default is 7 days (604800000ms). Lowering it means:
- Segments roll more frequently
- Retention and compaction can run sooner (they only apply to closed segments)
- Active segment is always recent

Set `segment.ms=86400000` (24h) for topics with low throughput where messages would otherwise sit in an open segment for 7 days before retention can touch them.

---

## Diagnostic Questions (Separate Seniors from Juniors)

**Q: A consumer is rebalancing every few minutes. What configs do you check?**
1. `max.poll.interval.ms` — is processing taking too long per batch?
2. `max.poll.records` — too many records → processing exceeds the interval
3. `session.timeout.ms` — is a GC pause killing the heartbeat?
4. `heartbeat.interval.ms` — is it close to `session.timeout.ms`?
5. `group.instance.id` — not set? Every restart causes rebalance

**Q: Throughput is low despite a fast broker. What producer configs do you tune?**
1. `linger.ms` — increase to 20-50ms (wait longer to fill batches)
2. `batch.size` — increase to 512KB or 1MB
3. `buffer.memory` — ensure there's enough buffer for accumulated batches
4. `compression.type` — enable `lz4` or `zstd` (reduces bytes on wire)
5. `max.in.flight.requests.per.connection` — ensure it's 5 (allows pipelining)

**Q: Messages are being duplicated. What configs do you check?**
1. `enable.idempotence` — is it `true`?
2. Is the consumer committing offsets correctly? (manual commit after processing)
3. Is there a consumer-side idempotency check (by `eventId`)?
4. Is `transactional.id` unique per producer instance? (two pods with same ID = fencing issues)

**Q: A topic's disk usage is growing unboundedly. What configs do you check?**
1. `retention.ms` — is it set to `-1` (infinite)?
2. `retention.bytes` — is it set to `-1`?
3. `segment.ms` — is it very long? (active segment never closes, retention never runs)
4. `cleanup.policy=compact` — is compaction actually running? Check `min.cleanable.dirty.ratio`
5. Is the topic receiving tombstones (null-value messages)? Check `delete.retention.ms`

---

## Questions You Should Ask the Interviewer

These show senior-level thinking:

- "What is the current partition strategy for high-cardinality keys?"
- "How do you handle schema evolution when multiple consumer versions are running simultaneously?"
- "What is your strategy for reprocessing historical events when a new service is deployed?"
- "How do you handle DLQ messages in production — manual replay or automated?"
- "What is your consumer lag SLA and how is alerting configured?"
