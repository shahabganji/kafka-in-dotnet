# Colleague Questions — Coverage Map

## First Colleague

> *"I would either want to hear it from a solution architecture perspective — what are the different use cases / common problems I can solve with it, common patterns, difference to queues. Or from a more theoretical perspective — partitions, replication, what are the guarantees, how it helps scaling reads and writes, etc."*

| Question | Covered? | Section in STORY.md |
|----------|----------|---------------------|
| Use cases / common problems Kafka solves | ✅ | §1 Opening, §2 Why Kafka |
| Common patterns | ✅ | §10 Reliable Messaging, §11 Operational Patterns |
| Difference to queues | ✅ | §2 Kafka vs Traditional Queues table |
| Partitions, replication | ✅ | §4 Partitions, §5 Brokers & Replication |
| What are the guarantees | ✅ | §5 Delivery guarantees |
| How it helps scaling reads and writes | ✅ | §4 Partitions & Consumer Groups |

---

## Second Colleague

> *"I don't know if your audience are devs only or also managers. I could imagine that they have different interests. I am more or less new to Kafka."*

| Question | Covered? | Section in STORY.md |
|----------|----------|---------------------|
| What issue does it solve | ✅ | §1 Opening, §2 Why Kafka |
| How can I determine if I really need it | ✅ | §2 When NOT to use Kafka |
| Is it possible to overdo it / how to identify | ⚠️ Partial | §2 "don't overdo it" rule — brief warning, no concrete smell list |
| How can the team grow into using it | ✅ | §11 Growing a team into Kafka |
| What additional software patterns do I need | ✅ | §10 Reliable Messaging Patterns |
| How to determine if I'm using it to its max potential | ❌ **Gap** | Not covered — see expansion below |
| How complicated is it to set up | ✅ | §11 Setup complexity |
| Risks: data leaks, security, privacy | ⚠️ **Shallow** | §11 mentions TLS/SASL/ACLs in one bullet — see expansion below |
| Is it doing all the magic out of the box | ✅ Implicitly | §5 (guarantees need config) + §10 (patterns you must add yourself) |
| Do I need to hire someone just for Kafka | ✅ | §11 "Do you need a dedicated Kafka engineer?" |

---

## Gap 1: "Am I using Kafka to its maximum potential?"

This question is not covered anywhere. Suggested content for §11 (Operational Patterns):

### Kafka Maturity Checklist

**Level 1 — Basic usage:**
- [ ] You have producers and consumers that work reliably
- [ ] You use consumer groups (not a single consumer per topic)
- [ ] You have manual offset commits (not auto-commit with no error handling)

**Level 2 — Production-ready:**
- [ ] You have a dead-letter topic strategy for poison messages
- [ ] Your consumers are idempotent (or you track processed IDs)
- [ ] You use Schema Registry to enforce contracts between services
- [ ] You have monitoring: consumer lag, broker health, producer error rates
- [ ] You have alerting on consumer lag thresholds

**Level 3 — Optimized:**
- [ ] Partitions are balanced and sized for your actual throughput (profiled, not guessed)
- [ ] You use compacted topics for reference data / lookup tables
- [ ] You leverage OpenTelemetry for end-to-end tracing across Kafka
- [ ] You use the Transactional Outbox pattern (not dual-write and pray)
- [ ] Topic naming conventions and serialization formats are standardized across teams

**Level 4 — Advanced:**
- [ ] You use stream processing (Streamiz or equivalent) for real-time aggregations/joins
- [ ] You have CDC (Debezium) for database-to-Kafka integration instead of manual outbox
- [ ] You use Kafka transactions for consume-transform-produce pipelines
- [ ] You can replay historical events from a topic for reprocessing or new consumers
- [ ] Multiple consumer groups subscribe to the same topics for different use cases (fan-out)

**Signs you're NOT using Kafka to its potential:**
- Every consumer group has exactly 1 consumer (you're not using parallelism)
- All your topics have 1 partition (no scaling headroom)
- Producers use `acks=0` in production (data loss risk)
- You have no monitoring — you don't know your consumer lag
- You're using Kafka as a simple queue (fire-and-forget, no replay, single consumer) — a queue would be cheaper
- You're producing and consuming JSON with no schema validation — breaking changes are discovered in production

---

## Gap 2: Security, Privacy, and Data Risks

The current STORY.md only mentions "TLS, SASL, ACLs" in a single bullet. This doesn't address the actual risks the colleague is asking about. Suggested expansion for §11:

### Security & Privacy — What Kafka Doesn't Do For You

**Transport security:**
- Kafka does NOT encrypt data in transit by default — you must configure TLS
- Client authentication is off by default — enable SASL (SCRAM, OAUTHBEARER, or mTLS)
- Without these, anyone on the network can read and produce messages

**Authorization:**
- Kafka ACLs control who can produce/consume to which topics
- Without ACLs, any authenticated client can read any topic — including topics with PII
- For multi-team environments: use topic prefixes + ACLs per team (e.g., `team-orders.*`)

**Data at rest:**
- Kafka stores data on disk **unencrypted by default**
- Managed services (Confluent Cloud, AWS MSK) offer encryption at rest
- Self-hosted: use disk-level encryption (LUKS, dm-crypt) or encrypted volumes

**PII and GDPR — the hard problem:**
- Kafka is an **append-only log** — you cannot delete a single record from the middle of a topic
- Retention policies (time or size) help, but "delete this user's data now" (GDPR right to erasure) is hard
- Strategies:
  - **Crypto-shredding:** encrypt PII per-user with a unique key; to "delete," destroy the key
  - **Compacted topics + tombstones:** produce a `null` value for the key to remove it from compacted topics
  - **Minimize PII in events:** use references (user ID) instead of embedding personal data
  - **Separate PII into dedicated topics** with short retention

**Message-level encryption:**
- For highly sensitive fields (credit card, health data), consider encrypting the message value before producing
- Consumers that need the data hold the decryption key; others see ciphertext
- This adds complexity but may be required for compliance (PCI-DSS, HIPAA)

**Common risks if you do nothing:**
| Risk | Consequence |
|------|-------------|
| No TLS | Data readable by anyone on the network |
| No SASL | Unauthorized producers can inject fake events |
| No ACLs | Any service can read any topic (PII leakage) |
| No encryption at rest | Disk theft/access exposes all data |
| PII in long-retention topics | GDPR compliance violation |
| No audit logging | Can't trace who produced/consumed what |

**Bottom line:** Kafka does NOT do security "out of the box." Every layer (transport, auth, authorization, data at rest, PII handling) requires explicit configuration. Budget for this in your setup.
