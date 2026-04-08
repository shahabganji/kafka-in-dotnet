# Kafka in .NET — Conference Talk (60 min)

> A story-driven talk that takes the audience from "why Kafka?" through core concepts, into practical .NET implementation with demos using Aspire, covering patterns, libraries, observability, and pitfalls.
>
> **Audience:** Developers and architects (junior to senior, .NET focus)

---

## Phase 1: The Hook & The Why (~10 min)

### 1. Opening: A Real-World Problem (5 min)

A couple of years ago, I was at a company and we wanted to write a new application — microservices if you will — but the problem was that these new services should run in parallel with the old one: legacy, classic, whatever you'd like to name them.

The first problem was that we were required to put the data in motion, and make sure that the system is also scaling quite well. We needed some sort of messaging infrastructure between the old application and all the newly created services.

Not only that, we did not have access to the legacy code and could not change it, and we had to find a way to put the data in motion. One option was to create triggers on tables inside the legacy database and write to an outbox table. Then having a background service fetching the records from outbox and putting it somewhere that could be consumed by other services.

That *somewhere* for us was **Apache Kafka**.

> 🎨 *Excalidraw slides 1–3: Legacy DB → Outbox Processor → Kafka → New Systems*

### 2. Why Kafka? When Kafka? (5 min)

**What problem does Kafka solve?**
- Putting data in motion between decoupled systems
- Event-driven architecture backbone
- High-throughput, low-latency, durable message streaming

**Kafka vs Traditional Message Queues**

| Aspect | Kafka | Traditional Queues (RabbitMQ, Service Bus) |
|--------|-------|--------------------------------------------|
| Model | Log-based stream (append-only) | Broker-dispatched queue |
| Replay | Yes — consumers control their offset | No — message removed after ack |
| Retention | Time/size-based (days, weeks, forever) | Until consumed |
| Consumer model | Consumer groups (each gets all messages) | Competing consumers (one gets each message) |
| Ordering | Per-partition guaranteed | Per-queue (varies) |
| Best for | Event streaming, CDC, audit logs, high fan-out | Task distribution, RPC, transient commands |

**When NOT to use Kafka:**
- Simple request-reply or low-volume point-to-point → a queue is enough
- You don't need replay, audit trail, or multiple independent consumers
- Your team is small and the operational overhead isn't justified

**The "don't overdo it" rule:** Not every service boundary needs a Kafka topic. Start with one well-understood use case, prove value, then expand. If you find yourself forcing Kafka into every integration, step back and ask: would a simple HTTP call or a queue suffice?

---

## Phase 2: Core Concepts (~15 min)

### 3. Kafka 101: The Fundamentals (5 min)

**Brief history:**
- 2011: Created at LinkedIn to handle activity stream data
- 2012: Open-sourced under Apache
- Today: Confluent is the primary commercial backer

**The core model: Producer → Topic → Consumer**

A service **produces** messages (records) to a **topic**. One or more **consumers** read from that topic. The producer and consumer are fully decoupled — the producer doesn't know or care who consumes.

**Records:**
- A record is a **Key/Value** pair
- Both key and value can be serialized in various formats: **JSON**, **Protobuf**, or **Avro** (Kafka's native format)
- The key determines which partition a record lands in

> 🎨 *Excalidraw slides 4–5: Producer → Topic → Consumer, Record structure (Key: 42, Value: shahab ganji)*

### 4. Scalability: Partitions & Consumer Groups (5 min)

**Partitions** are how Kafka scales a topic:
- Records are distributed across partitions based on a **hash of the key**
- Each partition is an ordered, immutable sequence of records
- Ordering is guaranteed **within a partition**, NOT across partitions in a topic

**Consumer Groups:**
- A consumer belongs to a consumer group
- Each partition is assigned to exactly one consumer in the group
- **Max parallelism = number of partitions** (extra consumers sit idle)
- Each consumer tracks its position via an **offset** stored in a special Kafka topic (`__consumer_offsets`)

**Practical advice on partition count:**
- Start with partitions in multiples of your broker count
- You can increase partitions later but **cannot decrease** without recreating the topic
- Profile: N partitions, then N×2, until throughput meets your needs
- Don't go crazy upfront — billions of events/day can work fine with 20-30 partitions on a 5-broker cluster

> 🎨 *Excalidraw slides 7–9: Partitions with records, consumer group assignment, scaling consumers*

### 5. Reliability: Brokers, Replication & Guarantees (5 min)

**The cluster:**
- A Kafka cluster consists of multiple **brokers** (servers)
- Each partition has one **leader** and N-1 **followers** (replicas)
- **In-Sync Replicas (ISR):** followers that are caught up with the leader

**Producer acknowledgment levels:**
- `acks=0` — fire and forget (fastest, least safe)
- `acks=1` — leader acknowledged (good balance)
- `acks=all` — all ISRs acknowledged (safest, higher latency)

**Delivery guarantees:**
- **At-most-once:** message may be lost, never duplicated
- **At-least-once:** message never lost, may be duplicated (most common)
- **Exactly-once:** via Kafka transactions + idempotent producer (highest overhead)

> 🎨 *Excalidraw slide 10: Broker cluster, leader/follower replication*

---

## Phase 3: Kafka in the .NET Ecosystem (~15 min)

### 6. Libraries Overview (3 min)

| Library | Level | Best For |
|---------|-------|----------|
| **Confluent.Kafka** | Low-level | Full control, custom pipelines, when you need every knob |
| **KafkaFlow** | High-level | Middleware pipeline, DI-friendly, teams wanting convention-over-configuration |
| **Streamiz** | Stream processing | Kafka Streams equivalent — stateful joins, aggregations, windowing |

**Rule of thumb:**
- Start with **Confluent.Kafka** to understand the fundamentals
- Move to **KafkaFlow** for production services needing middleware (serialization, retry, logging)
- Use **Streamiz** when you need real-time stream processing (aggregations, joins, windowed computations)

### 7. Live Demo: Producer & Consumer with Aspire (7 min)

> 📝 Code: [samples/01-aspire-setup.md](samples/01-aspire-setup.md)
> 📝 Code: [samples/02-producer-consumer.md](samples/02-producer-consumer.md)

- .NET Aspire orchestrates: Kafka (Redpanda) + Schema Registry + Aspire Dashboard
- Produce a `customer-upgraded` event with Confluent.Kafka
- Consume it in a worker service
- Show the Aspire dashboard: topology, topic inspection, consumer lag
- Then show the same flow with KafkaFlow for contrast

### 8. Schema Registry & Serialization (5 min)

> 📝 Code: [samples/03-schema-registry.md](samples/03-schema-registry.md)

**Why schema registry?**
- Enforces a contract between producers and consumers
- Catches breaking changes before they hit production
- Supports schema evolution (backward/forward compatibility)

**Format comparison:**
| Format | Schema Registry | Human Readable | Size | .NET Support |
|--------|----------------|----------------|------|--------------|
| JSON Schema | ✅ | ✅ | Largest | Native |
| Protobuf | ✅ | ❌ | Small | Google.Protobuf |
| Avro | ✅ | ❌ | Smallest | Apache.Avro |

**Topic design:**
- **Topic-per-type:** `customer-upgraded-v1`, `order-placed-v1` — simpler, clearer contracts
- **Multiple-types-in-one-topic:** flexibility but harder schema management
- Recommendation: start with topic-per-type unless you have a strong reason not to

### 9. Stream Processing with Streamiz (5 min)

> 📝 Code: [samples/06-streamiz.md](samples/06-streamiz.md)

**What are streaming applications?**

So far we've looked at a simple pattern: consume a message, process it, maybe produce to another topic. But what happens when your processing needs go beyond one-message-at-a-time? What if you need to:

- Count how many customers upgraded in the last hour?
- Join customer events with order events in real-time to enrich data?
- Filter and route events continuously without writing manual consumer loops?

These are **stream processing** problems. Instead of treating Kafka as a mailbox you poll, you treat it as a continuous, unbounded flow of data and define a **topology** — a pipeline of transformations that runs forever.

**The problem streaming apps solve:**
- **Real-time aggregation:** dashboards, counters, metrics that update as events arrive — not in batch overnight
- **Data enrichment via joins:** combine two streams (e.g., orders + customer profiles) without hitting a database per message
- **Continuous filtering & routing:** split one high-volume topic into multiple downstream topics based on rules
- **Windowed computation:** detect patterns over time windows (e.g., "more than 100 errors in 5 minutes")

**Streamiz** is the .NET library that brings Kafka Streams concepts to C#. The processing runs inside your .NET app — no Spark, no Flink, no external cluster. Kafka itself handles state backup, fault tolerance, and rebalancing.

**Key building blocks:**
| Concept | Description |
|---------|-------------|
| **KStream** | Unbounded stream of events — every record matters |
| **KTable** | Changelog — only the latest value per key (like a materialized view) |
| **Windowing** | Group events by time (tumbling, hopping, sliding) |
| **Joins** | Combine KStream + KTable or KStream + KStream in real-time |
| **State stores** | Local storage for aggregations, backed by Kafka changelog topics |

**When to reach for Streamiz instead of a plain consumer:**
- You need aggregations, joins, or windowed computations
- You want the Kafka Streams programming model but in .NET
- You want built-in state management without managing an external database for intermediate results

---

## Phase 4: Patterns & Practices (~12 min)

### 10. Reliable Messaging Patterns (6 min)

> 📝 Code: [samples/04-reliable-messaging.md](samples/04-reliable-messaging.md)

**Transactional Outbox**
- Problem: DB write + Kafka publish must be atomic
- Solution: write event to an `OutboxMessages` table in the same DB transaction, then a background processor publishes to Kafka
- Demo with EF Core + background service

**Idempotent Consumer**
- At-least-once delivery means duplicates are possible
- Track processed message IDs, skip duplicates
- Design consumers to be naturally idempotent where possible

**Dead-Letter Topic (DLT)**
- Poison messages that repeatedly fail processing
- Route to a DLT after N retries
- Alert, inspect, and optionally replay

**Kafka Transactions**
- Idempotent producer (`enable.idempotence=true`)
- Transactional produce: atomic writes across multiple partitions/topics
- Consume-transform-produce pattern with exactly-once semantics

### 11. Operational Patterns & Growing Into Kafka (6 min)

> 📝 Code: [samples/07-compacted-topics.md](samples/07-compacted-topics.md)

**Compacted Topics:**
- Unlike time-based retention, compacted topics keep the **latest value per key** forever
- Perfect for materializing state: config, user profiles, product catalog
- Tombstones (null value) signal deletion during compaction
- Demo: build a local cache from a compacted topic, handle upserts and deletes

**Change Data Capture (CDC):**
- Debezium captures row-level changes from the legacy DB and publishes to Kafka
- Ties back to the opening story: this is how we eventually replaced the manual outbox triggers
- Alternative: outbox processor pattern for when you control the source

**Growing a team into Kafka:**
1. Start with one well-understood use case (e.g., audit trail or notification fan-out)
2. Set up a shared Kafka environment with Aspire for local dev
3. Establish conventions: naming, serialization format, partition strategy
4. Invest in monitoring from day one (consumer lag is your best friend)
5. Expand gradually — don't boil the ocean

**Setup complexity — the honest answer:**
- **Managed services** (Confluent Cloud, AWS MSK, Azure Event Hubs with Kafka protocol): easiest path, handled for you
- **Self-hosted**: significant operational burden — you need ZooKeeper/KRaft, monitoring, upgrades, disk planning
- **Security basics:** TLS for encryption in transit, SASL for authentication, ACLs for authorization — not magic, needs explicit setup
- **Do you need a dedicated Kafka engineer?** For self-hosted at scale, yes. For managed, one team member with deep knowledge is usually enough

**Monitoring essentials:**
- Consumer lag (are consumers keeping up?)
- Under-replicated partitions (replication health)
- Broker disk usage and throughput
- Producer error rates

---

## Phase 5: Observability (~5 min)

### 12. OpenTelemetry Integration (5 min)

> 📝 Code: [samples/05-opentelemetry.md](samples/05-opentelemetry.md)

**The problem:** In async/event-driven systems, you lose the request-response call chain. A produce call and a consume call look like separate, unrelated operations.

**The solution:** Propagate **W3C Trace Context** via Kafka record headers so that a single trace spans producer → broker → consumer.

**OpenTelemetry in .NET + Kafka:**
- OTel semantic conventions for messaging (`messaging.system`, `messaging.destination.name`, `messaging.operation.type`)
- Inject trace context into Kafka headers on produce
- Extract trace context from Kafka headers on consume
- Aspire dashboard shows the full distributed trace

**Key takeaway:** If you invest in one thing beyond basic produce/consume, make it observability. You'll thank yourself when debugging a production issue at 2 AM.

---

## Phase 6: Wrap-Up (~3 min)

### 13. Summary & Resources (3 min)

**The journey:**
1. We started with a real problem — moving data between legacy and new systems
2. We learned what Kafka is and when it makes sense (and when it doesn't)
3. We explored the core concepts: topics, partitions, consumer groups, replication
4. We saw it in action with .NET using Confluent.Kafka, KafkaFlow, and Streamiz
5. We covered the patterns that make it production-ready: outbox, DLT, idempotency
6. We added observability so we can actually see what's happening

**Key takeaways:**
- Start simple, prove value, then expand
- Pick the right library for your use case
- Invest in observability from day one
- Don't overdo it — Kafka is powerful but not the answer to everything

**Resources:**
- [Confluent .NET Client](https://github.com/confluentinc/confluent-kafka-dotnet)
- [KafkaFlow](https://github.com/Farfetch/kafkaflow)
- [Streamiz](https://github.com/LGouellec/streamiz)
- [.NET Aspire + Kafka](https://learn.microsoft.com/en-us/dotnet/aspire/messaging/kafka-integration)
- [Confluent Blog: How to choose partition count](https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/)
- [OpenTelemetry Messaging Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/messaging/)

**GitHub repo with all demo code:** *(link at the end of the slides)*

---

*Total: ~60 minutes (55 min content + 5 min buffer for transitions/Q&A)*
