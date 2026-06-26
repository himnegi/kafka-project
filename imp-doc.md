# Important Project Explanation

## Project Name

- Kafka Production Mastery
- A production-style e-commerce order processing system built with Java 8, Spring Boot, Gradle, Kafka, Docker, Schema Registry, Prometheus, and Grafana.

## What This Project Does

- Takes customer orders through REST APIs.
- Publishes order events to Kafka topics.
- Uses Kafka consumers to process inventory and notifications.
- Uses Kafka transactions for atomic multi-topic writes.
- Handles failures using retry logic and a Dead Letter Queue.
- Provides admin APIs to inspect Kafka topics, brokers, consumer groups, and lag.
- Includes monitoring support using Micrometer, Prometheus, and Grafana.
- Demonstrates real production Kafka patterns, not just basic producer-consumer code.

## Main Use Case

- The project simulates an e-commerce order workflow.
- A customer places an order.
- The order service publishes an ORDER_CREATED event.
- Inventory service consumes the event and reserves stock.
- Notification service consumes the event and sends customer updates.
- When an order is confirmed, the system writes to multiple Kafka topics atomically.
- Failed messages are sent to a Dead Letter Queue for debugging and recovery.

## Architecture Flow

- Client sends request to Spring Boot REST API.
- OrderController receives the request.
- OrderService creates the order event.
- OrderProducer publishes the event to Kafka.
- Kafka stores the message in topics like orders.created.
- Consumers like InventoryConsumer and NotificationConsumer read from Kafka.
- If processing fails, error handling sends the message to orders.dlq.
- Admin APIs expose Kafka topic, broker, and consumer lag information.

## Important Kafka Topics

- orders.created: stores new order events.
- orders.updated: stores order status update events.
- orders.failed: stores failed order events.
- orders.dlq: stores messages that failed after retries.
- notifications.send: stores notification events.
- inventory.events: stores inventory-related events.

## Important Components

- OrderController: REST API layer for creating, confirming, failing, and load-testing orders.
- OrderService: business orchestration layer.
- OrderProducer: sends normal Kafka messages asynchronously.
- TransactionalOrderProducer: sends multiple Kafka messages in one transaction.
- InventoryConsumer: batch consumer that reserves stock and handles duplicate events.
- NotificationConsumer: single-record consumer that sends customer notifications.
- DlqConsumer: reads failed messages and logs failure context.
- KafkaClusterAdmin: exposes Kafka admin APIs for topics, brokers, and consumer lag.
- KafkaProducerConfig: producer configuration.
- KafkaConsumerConfig: consumer, retry, and DLQ configuration.
- KafkaTopicConfig: topic creation and partition/retention settings.

## Production Kafka Concepts Used

- Multi-broker Kafka cluster.
- Topic partitioning.
- Replication factor.
- Minimum in-sync replicas.
- Producer acknowledgments with acks=all.
- Idempotent producer.
- Manual offset commits.
- Batch consumers.
- Consumer groups.
- Consumer lag monitoring.
- Dead Letter Queue.
- Retry with backoff.
- Kafka transactions.
- Exactly-once-style atomic writes.
- Schema Registry and Avro support.
- Metrics and observability.

## How To Explain In Interview

- This is a production-grade Kafka learning project based on an e-commerce order processing system.
- The application exposes REST APIs to create and manage orders.
- When an order is created, the Spring Boot service publishes an event to Kafka.
- Different consumers process that event independently, such as inventory and notification services.
- For simple single-topic writes, it uses a normal asynchronous Kafka producer.
- For workflows that update multiple topics, it uses Kafka transactions so either all messages are committed or none are.
- Consumers use manual acknowledgment, so offsets are committed only after successful processing.
- Failures are retried, and after retries are exhausted, messages are sent to a Dead Letter Queue.
- The project also includes admin APIs and monitoring to check topics, brokers, consumer groups, and lag.

## One-Line Summary

- This project demonstrates how to build a real-world Kafka-based event-driven order processing system with producers, consumers, transactions, retries, DLQ, monitoring, and admin operations.
