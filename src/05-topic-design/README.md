# Demo 4 — Topic Design & Subject Name Strategies

> Back-ref: [src/04-schema-registry-evolution/README.md](../04-schema-registry-evolution/README.md) — that demo pinned the subject to `customer-upgraded-value` and called out `TopicNameStrategy` in passing. This demo zooms in on **why** that subject looked the way it did, and what the two alternatives buy you when one type per topic isn't enough.
> Forward-ref: [src/06-consumer-reliability/README.md](../06-consumer-reliability/README.md)

## What this demo is about

A *subject* is the unit Schema Registry uses to scope schema evolution. Every produce call ends in a Schema Registry lookup keyed by a subject string, and the **subject name strategy** is the function that turns `(topic, recordType)` into that string.

There are three strategies, each trading off two axes — *how many record types are allowed in one topic* and *whether the same record type can carry different schemas across topics*:

| Strategy | Subject formula | Multiple types in a topic | Different schemas across topics |
|---|---|---|---|
| `TopicNameStrategy` *(default)* | `<topic>-value` / `<topic>-key` | **Maybe** *(only via Avro union / Protobuf `oneof` / JSON union)* | **Yes** |
| `RecordNameStrategy` | `<namespace>.<RecordName>` *(Avro fullname)* | **Yes** | **No** *(same type ⇒ same schema everywhere)* |
| `TopicRecordNameStrategy` | `<topic>-<namespace>.<RecordName>` | **Yes** | **Yes** |

Source: *Kafka Streams in Action, 2nd ed.* (Bejeck), §3.2 — Table 3.1.

The three Avro records (`Contracts.Order`, `Contracts.OrderItem`, `Contracts.Customer`) are deliberately **boring** — the point is what changes around them when you flip the `SubjectNameStrategy` enum on `AvroSerializerConfig`, not the shape of the data.

**Aspire stack:** Kafka + Kafka UI + Schema Registry (`confluentinc/cp-schema-registry:7.8.0`) + six `AddCSharpApp` variants — one producer/consumer pair per strategy, every app registered with `.WithExplicitStart()`. Two dashboard commands (`01 · List subjects`, `99 · Delete all subjects`) drive the contrast between strategies.

`AutoRegisterSchemas = true` on every serializer — convenient for the demo since you can see new subjects appear as you produce. The README for [04-schema-registry-evolution](../04-schema-registry-evolution/README.md) covers the production stance (register from CI, never auto in prod); see the anti-patterns section below.

## Patterns demonstrated

- **`AvroSerializerConfig.SubjectNameStrategy`** — a single-line flip per producer/consumer. The same Avro records and the same Schema Registry produce three completely different subject layouts depending on this enum.
- **One-type-per-topic via `TopicNameStrategy`** — what `04-schema-registry-evolution` already used. Subjects are `orders-tn-value` and `customers-tn-value`. Schema for `Order` on a different topic would be a different subject — that's how you carve out a hard topic-level break.
- **Multi-type-per-topic via `RecordNameStrategy`** — co-locating logically-related events on one topic so a single consumer can keep ordering across them. Subjects are the Avro fullnames `Contracts.Order` and `Contracts.OrderItem`. Both subjects are global — the same record type produced to a different topic reuses the same subject.
- **Per-topic schema scope of one type via `TopicRecordNameStrategy`** — the legacy `purchases-trn` and the new `interactions-trn` topics both carry `Contracts.Order` but with two **independent** subjects (`purchases-trn-Contracts.Order` vs `interactions-trn-Contracts.Order`). Either could evolve in isolation.
- **Avro fullname (`namespace.recordName`) drives the Record/TopicRecord subjects.** The serializer reads it straight off the schema string — no attribute or reflection trick needed. Switch to JSON Schema and the subject comes from the schema's `title` field instead, which defaults to the .NET type's short name unless you teach NJsonSchema to use the FQN.
- **`GenericRecord` consumers for multi-type topics.** A `ConsumerBuilder<string, T>` with `T = GenericRecord` plus an `AvroDeserializer<GenericRecord>` switches on `record.Schema.Fullname` per message. `SpecificRecord` only works for single-type topics.

## Anti-patterns / pitfalls (called out in the demo)

- **Defaulting to `RecordNameStrategy` for "future-proofing".** The "same type ⇒ same schema everywhere" coupling is global. Two teams owning two topics end up co-owning every field added to that record. Stay on `TopicNameStrategy` until you have a concrete reason to break out — then prefer `TopicRecordNameStrategy` over `RecordNameStrategy`.
- **Multi-type topics with `TopicNameStrategy` + a hand-rolled discriminator.** People reach for a `Type` field on a base record and a polymorphic JSON converter. It works for one team. Schema Registry has no idea those are distinct types — every change to either branch is a schema change to the union, and every consumer has to handle every branch. If you actually need multiple types per topic, use `RecordNameStrategy` or `TopicRecordNameStrategy` and let the registry track each type as its own subject.
- **`AutoRegisterSchemas = true` in production.** This demo uses it to make the subject churn visible from the dashboard. In prod a typo in a class name silently registers a new subject — particularly nasty under `RecordNameStrategy` where the typo becomes a global new contract. Keep it `false` outside dev and drive registration from CI.
- **Mixing strategies on key vs value with no plan.** Confluent's serializer lets you set `KeySubjectNameStrategy` and `ValueSubjectNameStrategy` independently — handy, but if you don't write down which is which per topic, ops can't reproduce a working consumer config from the topic name alone.
- **Forgetting to set the strategy on the consumer.** The consumer's `AvroDeserializer<T>` doesn't enforce strategy — it resolves by schema id off the wire — but if you ever add `UseLatestVersion = true` or attach rules, the consumer's `SubjectNameStrategy` matters too. Keep them aligned with the producer.

## Demo flow

The full click-by-click runbook lives in **[DEMO-FLOW.md](./DEMO-FLOW.md)**. The shape:

1. `aspire run` → dashboard appears, all apps in *Disabled (explicit start)*.
2. Click `01 · List subjects` — empty.
3. **TopicNameStrategy.** Start `producer-topic-name` + `consumer-topic-name`. Watch a few messages flow. Click `01 · List subjects` → `["customers-tn-value", "orders-tn-value"]`.
4. Stop the pair. Click `99 · Delete all subjects`.
5. **RecordNameStrategy.** Start `producer-record-name` + `consumer-record-name`. Click `01 · List subjects` → `["Contracts.Order", "Contracts.OrderItem"]` — the topic name is *gone* from the subject.
6. Stop, reset.
7. **TopicRecordNameStrategy.** Start `producer-topic-record-name` + `consumer-topic-record-name`. Click `01 · List subjects` → `["interactions-trn-Contracts.Order", "purchases-trn-Contracts.Order"]` — same record type, two distinct subjects, one per topic.

## Files in this demo

- `AppHost.cs` — Aspire orchestration: Kafka + Kafka UI + Schema Registry + three producer/consumer pairs (all `WithExplicitStart`). Includes the two dashboard commands.
- `aspire.config.json` — points the Aspire CLI at `AppHost.cs`.
- `TopicNameProducer.cs` / `TopicNameConsumer.cs` — `SubjectNameStrategy.Topic`. Producer pumps `Order`s to `orders-tn` and `Customer`s to `customers-tn`. Consumer subscribes to both with `GenericRecord` so it can see both shapes.
- `RecordNameProducer.cs` / `RecordNameConsumer.cs` — `SubjectNameStrategy.Record`. Producer co-locates `Order` and `OrderItem` on one topic `commerce-events-rn`. Consumer switches on `Schema.Fullname` per message.
- `TopicRecordNameProducer.cs` / `TopicRecordNameConsumer.cs` — `SubjectNameStrategy.TopicRecord`. Producer publishes `Order` to two topics; consumer reads both. Schema fullnames match across topics, but subjects don't.
- Avro records (`Order`, `Customer`, `OrderItem`) are inlined at the bottom of each file with a hand-written `_SCHEMA` and `Get`/`Put` shape — file-based programs are single compilation units, so each file carries the types it needs (same pattern as `04-schema-registry-evolution`).

## References

- *Kafka Streams in Action, 2nd ed.* — Bill Bejeck, §3.2 (Subject name strategies). Figures 3.6, 3.7, 3.8 and Table 3.1 are the source for the slide diagrams.
- [Confluent — Schema Subjects & Subject Naming Strategies](https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html#subject-name-strategy)
- [Confluent.SchemaRegistry — `SubjectNameStrategy` enum](https://docs.confluent.io/platform/current/clients/confluent-kafka-dotnet/api/Confluent.SchemaRegistry.SubjectNameStrategy.html)
- Back-ref: [src/04-schema-registry-evolution/README.md](../04-schema-registry-evolution/README.md)
