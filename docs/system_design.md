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

## 3 Assumptions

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
15. Kafka retains events for 7 days. Events can be replayed within this retention period.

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

| Column Name | Data Type | Description |
|---|---|---|
| provider_id | VARCHAR(100) | Identifier of the external provider |
| event_id | VARCHAR(255) | Provider-scoped unique event identifier |
| event_type | VARCHAR(100) | Type of webhook event |
| payload_hash | VARCHAR(64) | Hash of the event payload |
| processed_at | TIMESTAMPTZ | Time when the event was processed |

**Primary Key:** (`provider_id`, `event_id`)

The combination of provider ID and event ID uniquely identifies
an event across all external providers.

If the same provider sends the same event ID with an identical
payload, the event is treated as a duplicate.

If the payload differs, the event is flagged for investigation.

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

# 7. Event Processing Flow

The system processes webhook events asynchronously using Kafka and a consumer group. This approach allows the system to handle high incoming traffic while ensuring that accepted events can be recovered if processing components fail.

## 7.1 Webhook Event Reception

1. An external provider sends a webhook request to the API Gateway.
2. The API Gateway routes the request to an available webhook ingestion service instance.
3. The ingestion service verifies the provider's signature and validates the request.
4. The event identifier, event type and payload are extracted.
5. The validated event is published to the Kafka main topic.

## 7.2 Durable Event Acceptance

1. Kafka receives the event from the producer.
2. Kafka stores the event in the appropriate topic partition.
3. The producer waits for the required broker acknowledgements.
4. Once Kafka confirms successful durable acceptance, the ingestion service returns an HTTP success response to the provider.

If Kafka is unavailable or cannot safely accept the event, the ingestion service must not return a success response. The provider can retry the request later.

## 7.3 Asynchronous Event Processing

1. The consumer group reads events from Kafka.
2. Events are distributed across available consumers based on Kafka partition assignments.
3. Each consumer processes the received event independently.
4. The consumer identifies the event type and performs the appropriate business operation.
5. Business data and event-processing information are updated in PostgreSQL.

## 7.4 Duplicate Event Handling

1. The consumer checks the event ID in the `processed_events` table.
2. If the event ID does not exist, the event is treated as new.
3. The event ID and payload hash are inserted into the database.
4. The corresponding business operation is performed.
5. If the event ID already exists with the same payload hash, the event is treated as a duplicate and the business operation is skipped.
6. If the same event ID arrives with a different payload hash, the event is flagged for investigation.

The duplicate check and business data update are performed within the same database transaction.


## 7.5 Atomic Business Processing

For each new event, the consumer performs the following
operations within a single PostgreSQL transaction:

1. Insert the provider ID, event ID and payload hash into the processed_events table.
2. Apply the appropriate business data update.
3. Insert an outbox record if downstream communication is required.
4. Commit the transaction.

The composite primary key on provider_id and event_id prevents concurrent consumers from processing the same event more than once.

If any operation fails, the entire transaction is rolled back.

The Kafka offset is committed only after successful database processing or safe handling of a duplicate.

## 7.6 Kafka Offset Management

Kafka consumer offsets are committed only after the corresponding database transaction has successfully completed.

If a consumer crashes before committing its offset, Kafka can deliver the event again.

The unique event ID constraint in PostgreSQL prevents the repeated delivery from causing the same business operation to execute again.

This provides at-least-once event delivery with effectively-once business processing.

## 7.7 Event Retry and Dead Letter Queue

If an event fails during processing due to a temporary error:

1. The event is routed to a retry mechanism.
2. The system waits before attempting processing again.
3. The event is retried according to the configured retry policy.
4. If all retry attempts fail, the event is moved to the Dead Letter Queue (DLQ).
5. Failed events can be investigated and reprocessed after the underlying issue is resolved.


## 8 Trade-offs, Limitations and Future Improvements

The proposed architecture uses multiple technologies and design patterns to achieve scalability, reliability and data consistency.

However, every architectural decision involves certain trade-offs and limitations.

## 8.1 Architectural Trade-offs

### 1. Apache Kafka vs Synchronous Processing

**Decision:** Use Apache Kafka for asynchronous event processing.

**Advantages:**
- Separates event ingestion from business processing.
- Handles high incoming traffic.
- Buffers events during sudden traffic spikes.
- Supports parallel processing through partitions and consumer groups.
- Allows unprocessed events to be recovered.

**Trade-offs:**
- Introduces additional infrastructure and operational complexity.
- Requires proper configuration of brokers, partitions and replication.
- Event processing may be delayed when consumer lag increases.

### 2. At-Least-Once Delivery vs Exactly-Once Processing

**Decision:** Use at-least-once event delivery with idempotent processing.

**Advantages:**
- Events can be redelivered if a consumer crashes.
- Reduces the risk of losing accepted events.
- Database unique constraints help prevent duplicate business operations.

**Trade-offs:**
- Consumers may receive the same event multiple times.
- Duplicate detection requires additional database operations.
- External side effects require their own idempotency mechanisms.


## 8.2 Future Improvements

The architecture can be enhanced further as traffic and business requirements increase.

1. **Multi-Region Deployment:** Deploy the system across multiple regions to improve disaster recovery and regional availability.

2. **Advanced Auto-Scaling:** Automatically scale ingestion instances and consumers based on incoming traffic and Kafka consumer lag.

3. **Object Storage Integration:** Store large raw webhook payloads in object storage for long-term archival and retrieval.

4. **Improved Observability:** Introduce advanced dashboards, distributed tracing and automated anomaly detection.

5. **Advanced Retry Management:** Use configurable retry policies and separate retry handling for different failure categories.

These improvements can be introduced based on actual workload measurements and future business requirements.


# 9. Scalability and Performance

The system is designed to handle approximately 1 TB of incoming webhook data per day while maintaining efficient event ingestion and processing.

Scalability is achieved through horizontal scaling, Kafka partitioning, asynchronous processing and efficient resource management.

## 9.1 Horizontal Scaling

Horizontal scaling allows the system to increase its processing capacity by adding more service instances.

The following components support horizontal scaling:

- **API Gateway:** Multiple instances distribute incoming requests and prevent a single gateway instance from becoming overloaded.
- **Webhook Ingestion Service:** Multiple instances accept and validate webhook requests concurrently.
- **Kafka Cluster:** Additional brokers provide more resources for storing and distributing event data.

## 9.2 Kafka Partitioning

Kafka topics are divided into multiple partitions to support parallel event processing.

- Each partition stores an ordered sequence of events.
- Multiple consumers in the same consumer group can process different partitions concurrently.
- Each partition is assigned to at most one consumer in a consumer group at a time.
- A suitable partition key, such as a business entity ID, can help maintain event ordering for related entities.

The number of partitions should be selected based on expected throughput, ordering requirements and consumer capacity.

## 9.3 Handling Traffic 

Webhook traffic may increase suddenly due to business activity or external provider retries.

Kafka acts as a buffer between webhook ingestion and event processing.

For example:

- Normal incoming traffic: 1,000 events per second.
- Sudden incoming traffic: 10,000 events per second.
- Available processing capacity: 2,000 events per second.

In this situation, Kafka temporarily stores the additional events until consumers have enough capacity to process them.

The system can scale consumer instances and other infrastructure components to reduce the backlog.

## 9.4 Asynchronous Processing

The system uses asynchronous processing to separate webhook ingestion from business operations.

- The ingestion service publishes validated events to Kafka.
- Consumers process events independently.

This allows incoming events to be accepted quickly without waiting for all business operations and downstream communication to finish.

# 10. Conclusion

The proposed webhook processing architecture is designed to handle approximately 1 TB of incoming webhook data per day while maintaining scalability, reliability and data consistency.

The system uses an API Gateway with load-balancing capabilities to distribute incoming requests across multiple ingestion service instances. Apache Kafka provides durable event storage and asynchronous processing, allowing the system to handle high traffic volumes and sudden traffic spikes.

A Kafka consumer group processes events in parallel, while PostgreSQL maintains processed event information and business records. Unique event identifiers and database transactions help prevent duplicate business operations when webhook providers retry requests.

The transactional outbox pattern ensures that notifications are safely stored and delivered to downstream services, even when those services become temporarily unavailable. Retry mechanisms and a Dead Letter Queue provide additional protection against processing failures.

Furthermore, monitoring, centralized logging and distributed tracing help engineers identify failures, investigate issues and maintain system performance.

Overall, this architecture provides a scalable and reliable foundation for processing high-volume webhook events while ensuring that accepted events can be recovered and business operations are not unnecessarily repeated.