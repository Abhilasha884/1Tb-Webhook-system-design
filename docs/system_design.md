# 1. Problem Statement

## 1.1 Background

Webhooks are HTTP-based notifications sent from one application to another when a specific event occurs. They allow applications to communicate automatically without requiring continuous polling.

For example, when a customer completes a payment, a payment provider can send a webhook notification to an e-commerce application to inform it about the payment status.

As the number of webhook events increases, processing and managing these events becomes challenging.
## 1.2 Objective

The objective of this design is to develop a **scalable and reliable webhook processing architecture** capable of handling approximately **1 TB of incoming webhook data per day**.

The system should:

- Accept webhook events from multiple external providers.
- Handle high-volume traffic and sudden traffic spikes.
- Process events asynchronously.
- Prevent duplicate business operations.
- Ensure reliable event storage and processing.
- Recover from component failures without losing accepted events.

# 2. Requirements

## 2.1 Functional Requirements

The system must provide the following functionalities:

1. **Webhook Ingestion**
   - Accept incoming webhook requests from multiple external providers.
   - Support JSON Payloads
   - Validate incoming webhook requests before accepting them.
   - Acknowledge events

2. **Duplicate Event Handling**
   - Identify duplicate events using a unique event identifier.
   - Prevent the same business operation from being executed multiple times.
   - Detect conflicting payloads received with the same event identifier.

3. **Failure Handling**
   - Retry events when temporary processing failures occur.
   - Move repeatedly failing events to a Dead Letter Queue (DLQ).
   - Support recovery and reprocessing of failed events.

4. **Data Management**
   - Store processed event information.
   - Maintain business data in a database.
   - Support reliable communication with downstream services.

5. **Monitoring**
   - Monitor incoming event traffic.
   - Monitor Kafka consumer lag
   - Track processing failures and consumer lag.
   - Generate alerts for critical system failures.

## 2.2 Non-Functional Requirements

The system should satisfy the following quality requirements:

1. **Scalability**
   - Handle approximately 1 TB of incoming webhook data per day.
   - Allow horizontal scaling of ingestion services and processing workers.
   - Support traffic spikes without losing accepted events.

2. **Reliability**
   - Prevent accepted events from being lost during component failures.
   - Support event redelivery and recovery.
   - Ensure reliable processing even when individual components become unavailable.

3. **Data Consistency**
   - Prevent duplicate business operations.
   - Use database transactions to maintain consistent business records.
   - Ensure event processing and business updates are handled safely.

4. **Fault Tolerance and Availability**
   - Keep webhook ingestion and processing services highly available.
   - Minimize service downtime during failures and maintenance.
   - Avoid Single point of failure.

5. **Security**
   - Verify webhook authenticity using provider signatures.
   - Protect sensitive information during transmission and storage.
   - Prevent unauthorized access to webhook endpoints and internal services.

## 3.1 Assumptions

The following assumptions are used for the initial system design and capacity planning:

1. The system ingests approximately 1 TB of webhook data daily.
2. Average ingestion throughput is approximately 11.57 MB/s.
3. Average webhook payload size is assumed to be 10 KB.
4. Average arrival rate is approximately 1,157 events/sec.
5. Peak traffic is assumed to be 5× average traffic, approximately 5,787 events/sec.
6. Webhooks arrive as JSON payloads over HTTP POST.
7. Each event has a provider-scoped unique event identifier.
8. Apache Kafka provides durable event buffering with a replication factor of three.
9. PostgreSQL stores business records and event-processing metadata.
10. Event delivery follows an at-least-once model.
11. Multiple worker instances process events asynchronously.
12. Database transactions and unique constraints enforce idempotent database operations.
13. Accepted events must remain recoverable even if processing workers or downstream services become unavailable
14. Events that cannot be processed after the configured retry attempts are moved to a kafka Dead Letter Queue.

# 4. Capacity Estimation

## 4.1 Daily Incoming Data Volume

The system is expected to receive approximately 1 TB of webhook event data per day.

For estimation, we assume:

- 1 TB = 1,000 GB
- 1 GB = 1,000 MB
- 1 day = 86,400 seconds

The total incoming data volume is:

- Daily: 1,000 GB
- Hourly: 41.67 GB
- Per minute: 694.44 MB
- Per second: 11.57 MB


# 5. High-Level Architecture

## 5.1 Architecture Diagram

The proposed architecture uses an asynchronous event-processing model with Apache Kafka as the durable message broker.

The system separates webhook ingestion from event processing so that incoming events can be accepted quickly and processed independently by multiple workers.

```mermaid
flowchart TD
    A[External Webhook Providers] --> B[Load Balancer]
    B --> C[API Gateway Cluster]
    C --> D[Webhook Ingestion Service]

    D --> E{Validate Request}
    E -->|Invalid| F[Reject Request]
    E -->|Valid| G[Kafka Producer]

    G --> H[(Apache Kafka Cluster)]
    H --> I[Consumer Group]

    I --> J[(PostgreSQL Database)]
    I --> K[Retry Mechanism]
    K -->|Retry| H
    K -->|Retries Exhausted| L[(Dead Letter Queue)]

    I --> M[Downstream Services]

    N[Monitoring and Alerting] -.-> B
    N -.-> C
    N -.-> D
    N -.-> H
    N -.-> I
    N -.-> J
    N -.-> K
    N -.-> L
    N -.-> M
```


## 5.2 Component Responsibilities

### 1. External Webhook Providers

External applications send webhook events to our system whenever an event occurs.

For example, a payment provider may send a notification when a customer completes a payment.

### 2. Load Balancer

The load balancer distributes incoming webhook requests across multiple ingestion service instances.

This prevents a single server from handling all incoming traffic and improves availability.

### 3. API Gateway

The API Gateway acts as the entry point for incoming HTTP requests.

Its responsibilities include:

- Request routing.
- Rate limiting.
- Access control.
- Basic request validation.

### 4. Webhook Ingestion Service

The ingestion service receives webhook requests and validates them before accepting the events.

Its responsibilities include:

- Verifying webhook signatures.
- Validating JSON payloads.
- Checking required event fields.
- Publishing valid events to Kafka.
- Returning an HTTP acknowledgement after Kafka confirms durable acceptance.

### 5. Apache Kafka

Apache Kafka acts as the durable message broker.

Its responsibilities include:

- Storing accepted webhook events.
- Buffering events during traffic spikes.
- Supporting asynchronous processing.
- Allowing multiple consumers to process events in parallel.
- Supporting event replay and recovery within the configured retention period.

Kafka uses multiple partitions and replicas to support scalability and durability.

### 6. Consumer Group and Webhook Workers

Consumer workers read events from Kafka and process them independently.

Their responsibilities include:

- Reading events from assigned Kafka partitions.
- Checking for duplicate event IDs.
- Executing business operations.
- Updating PostgreSQL records.
- Handling processing failures.
- Committing Kafka offsets after successful database transactions.

Multiple worker instances can run in parallel to increase processing capacity.

### 7. PostgreSQL Database

PostgreSQL stores event-processing metadata and business information.

It maintains:

- Processed event identifiers.
- Event payload hashes.
- Business records such as payment and order information.
- Outbox records for reliable downstream notifications.

Unique constraints and database transactions help prevent duplicate business operations.

### 8. Retry Mechanism

The retry mechanism handles temporary processing failures.

Failed events can be retried using exponential backoff to avoid overwhelming unavailable services.

### 9. Dead Letter Queue (DLQ)

Events that repeatedly fail processing are moved to the Dead Letter Queue.

The DLQ allows failed events to be investigated, corrected and reprocessed when appropriate.

### 10. Monitoring and Alerting

Monitoring tracks the health and performance of the system.

Important metrics include:

- Incoming webhook requests.
- Event processing throughput.
- Kafka consumer lag.
- Processing failures.
- Retry counts.
- DLQ event counts.
- Database health and resource usage.

Alerts are generated when critical failures or unusual traffic conditions occur.

## 5.3 Architecture Design Explanation

The architecture separates event ingestion and event processing using Apache Kafka.

When a webhook request arrives, the ingestion service validates the request and publishes the event to Kafka. The service acknowledges the request only after the event has been durably accepted by Kafka.

Webhook workers consume events asynchronously from Kafka and update the PostgreSQL database.

If a worker or downstream service becomes unavailable, accepted events remain available in Kafka and can be processed again after recovery.

Duplicate deliveries are handled using unique event identifiers and database transactions to prevent repeated business operations.

This architecture provides scalability, reliable event storage, asynchronous processing and recovery from component failures.

# 6. Database Design

The system is designed to process different types of webhook events from multiple external providers.

Since webhook events can represent different business operations, the database design separates common event-processing information from business-specific data.

PostgreSQL is used to maintain event-processing records, business data and reliable downstream communication.

## 6.1 Processed Events Table

The `processed_events` table stores information about successfully processed webhook events.

| Column Name | Data Type | Description |
|---|---|---|
| event_id | VARCHAR(255) | Unique identifier of the webhook event (Primary Key) |
| provider_id | VARCHAR(100) | Identifier of the external event provider |
| event_type | VARCHAR(100) | Type of webhook event |
| payload_hash | VARCHAR(64) | Hash of the event payload |
| processed_at | TIMESTAMP | Time when the event was processed |

This table helps identify duplicate event deliveries and prevent repeated business operations.

## 6.2 Business Data Storage

Webhook events may represent different business operations, such as payments, orders, user registrations, shipments and inventory updates.

Therefore, business data should be stored according to the requirements of the application.

For example:

- Payment events may update payment records.
- Order events may update order records.
- User events may update user records.
- Shipment events may update shipment records.

Each business domain can maintain its own database tables with appropriate fields, constraints and relationships.

The event-processing system does not assume that every webhook represents a payment.

## 6.3 Transactional Outbox Table

The `outbox_events` table stores events that need to be delivered to downstream services.

| Column Name | Data Type | Description |
|---|---|---|
| id | BIGSERIAL | Unique outbox record identifier (Primary Key) |
| event_type | VARCHAR(100) | Type of event to be published |
| aggregate_id | VARCHAR(255) | Related business entity identifier |
| payload | JSONB | Event data to be delivered |
| status | VARCHAR(30) | Delivery status |
| created_at | TIMESTAMP | Time when the outbox record was created |

The outbox pattern ensures that business data updates and downstream event creation happen within the same database transaction.

## 6.4 Database Transaction and Consistency

Event processing follows the following transaction:

1. A consumer receives an event from Kafka.
2. The consumer checks the `processed_events` table using the unique event ID.
3. If the event is new, its event ID and payload hash are inserted.
4. The appropriate business data is inserted or updated based on the event type.
5. An outbox record is inserted if downstream communication is required.
6. All database operations are committed together in a single transaction.
7. After the database transaction succeeds, the Kafka consumer commits its offset.

If the same event is received again with the same payload, it is treated as a duplicate and its business operation is not repeated.

If the same event ID arrives with a different payload, it is flagged for investigation.

This approach supports different webhook event types while maintaining reliable processing and data consistency.