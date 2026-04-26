# Demo 6 — Stream Processing with Streamiz

> Story reference: [dry-run/STORY.md §13](../../STORY.md)
> Canonical spec: [src/11-streamiz/README.md](../../../../src/11-streamiz/README.md)

## What this demo is about

Up to this point the demos have been "consume one record, do one thing." Streamiz turns that on its head: the application **is** the topology, written declaratively, and the runtime owns the work loop, the state, and the changelog.

The demo runs two Avro-encoded input topics — `orders` (one record per order) and `order-items` (many records per order, keyed by `OrderId`) — through a Streamiz pipeline that:

1. Maintains a **per-order running total** in a state store as items arrive.
2. Detects the **single update** that pushes an order across the **20 EUR loyalty threshold** (a one-shot trigger flag in the aggregate state — every other update is filtered out).
3. **Joins** the trigger to the `orders` `KTable` to enrich it with the `CustomerId`.
4. Publishes a `CustomerLoyaltyUpgraded` event to a third Avro-encoded topic.

**Aspire stack:** Kafka + Kafka UI + Confluent Schema Registry + a `topic-init` sidecar that creates the three topics + a `schema-init` sidecar that registers the three Avro schemas, plus three C# apps that all `WaitForCompletion` on the inits — `producer` (Confluent.Kafka), `loyalty-streamiz` (Streamiz topology), and `loyalty-consumer` (KafkaFlow consumer of the loyalty topic, deliberately a *different* client library than the producer to show the wire format is what matters, not the SDK).

## Patterns demonstrated

- **Topology as the program.** `StreamBuilder` produces an immutable `Topology`; `KafkaStream` runs it. The `Main` of `LoyaltyApp.cs` is one-line-per-step DSL — no consumer poll loop, no manual offsets.
- **`KStream` vs `KTable`.** Items are an event stream (every record is meaningful); orders are a lookup table (only the latest per key matters). Different mental models, different DSL methods.
- **Stateful aggregation with explicit `Materialized` + state store.** `Stores.InMemoryKeyValueStore(...)` is wrapped in `Materialized<...>` and given a key/value SerDes pair — the changelog topic is auto-created so the state survives restarts.
- **Custom aggregate state with `JsonSerDes<T>`.** The aggregate carries `(Total, TriggeredEver, TriggeringNow)`; serialized via Streamiz' built-in Newtonsoft-backed JSON SerDes. Avro is for the wire; JSON is fine for an internal state store.
- **One-shot trigger via aggregate state.** The aggregator detects the *transition* from below to at-or-above 20 EUR and sets `TriggeringNow = true` only on that update; downstream `Filter` keeps just that record. No external dedupe store needed.
- **`KStream`–`KTable` inner equi-join.** The trigger stream and the orders table are co-partitioned on `OrderId`, so the join is a local lookup — no repartitioning hop.
- **Avro on the wire, schema registered up front.** Both `producer` and `loyalty-streamiz` use `SchemaAvroSerDes<T>` (Streamiz) / `AvroSerializer<T>` (Confluent) with `AutoRegisterSchemas = false`; the `schema-init` sidecar POSTs each schema to `/subjects/<name>-value/versions` before any app starts.
- **Topics + schemas as part of the orchestration.** Aspire `WaitForCompletion(topicInit)` and `WaitForCompletion(schemaInit)` make "the broker is ready" and "the subjects exist" first-class preconditions for `producer` and `loyalty-streamiz` alike.

## Anti-patterns / pitfalls (called out in the demo)

- **Re-implementing aggregation in a plain consumer.** A loop that holds a `Dictionary<orderId, total>` will lose state on restart, doesn't replay correctly, and has to grow its own dedupe story. Streamiz gives you the changelog for free — that's the whole point.
- **Auto-registering schemas at runtime.** Same fire-alarm as in Demo 3: in production the registry should be populated by CI/init, not by whichever producer pod started first. Schema-init sidecar models that.
- **`AllowAutoCreateTopics = true` plus accidental writes.** A typo'd topic name in `.To(...)` silently creates a new topic with broker defaults. Pre-creating topics in `topic-init` makes typos fail loudly.
- **Forgetting that `KTable.Filter` emits tombstones.** A filter on a `KTable` re-emits a delete when a record stops matching. Doing the threshold filter on the `KStream` (after `ToStream()`) avoids that subtlety; if you genuinely want a filtered table, know what tombstones mean for joins.
- **Treating the changelog topic as private.** It's a real topic on the broker; it has retention, replication, and a name (`<app-id>-<store-name>-changelog`). Size it intentionally, don't ignore it.
- **Wrong co-partitioning.** A `KStream`–`KTable` join needs both sides keyed and partitioned on the same field. The producer here keys both topics on `OrderId` — change one side's key and the join silently produces nothing.
- **Single Streamiz instance treated as "the cluster."** Demo runs one node for clarity; in prod you scale by partition count and rely on the rebalance protocol — not by spinning up a second copy of the same app on the same machine.

## Topology walkthrough

The topology in `LoyaltyApp.cs` reads top-to-bottom; each step has a one-line `//` comment in the file. In English:

```
order-items (KStream<orderId, OrderItem>) ──► GroupByKey ──► Aggregate
                                                              │
                                                              ▼
                                                  KTable<orderId, OrderRunningTotal>
                                                              │
                                                              ▼
                                                          ToStream
                                                              │
                                                              ▼
                                          Filter(TriggeringNow == true)
                                                              │
                                                              ▼
                                          Join(orders KTable, by orderId)
                                                              │
                                                              ▼
                                          MapValues → CustomerLoyaltyUpgraded
                                                              │
                                                              ▼
                                          To "customer-loyalty-upgraded" (Avro)

orders (KTable<orderId, Order>)  ─────────────────────────────┘  (lookup side of the join)
```

Aggregate state — kept in the `order-running-totals` in-memory store, mirrored to a changelog topic:

```
record OrderRunningTotal(double Total, bool TriggeredEver, bool TriggeringNow);
```

`TriggeringNow` is true only on the **single** update that crosses 20 EUR; every later item update produces an aggregate with `TriggeringNow = false`, so the downstream `Filter` drops it.

## Demo flow

1. `aspire run` from this folder — Aspire boots Kafka, Kafka UI, Schema Registry, then the `topic-init` and `schema-init` sidecars. The producer and `loyalty-streamiz` block on both completing.
2. Once both inits go green, the producer starts emitting one Order followed by 4–6 OrderItems per order, each ~800 ms apart, with the catalog priced so the running total crosses 20 EUR around item 3.
3. Watch `customer-loyalty-upgraded` in Kafka UI: exactly one record per order, with `CustomerId`, `OrderId`, and the `TotalAmount` at the moment of crossing.
4. Inspect the registry's subjects (`orders-value`, `order-items-value`, `customer-loyalty-upgraded-value`) and the auto-created changelog topic for the running-totals store.

## Files in this demo

- `AppHost.cs` — Aspire orchestration. Adds Kafka + Kafka UI + Schema Registry, pre-wraps each `.avsc` into a registry payload at AppHost-start, runs `topic-init` and `schema-init` as sidecars, then starts `producer` and `loyalty-streamiz` with `WaitForCompletion` on both inits.
- `aspire.config.json` — points the Aspire CLI at `AppHost.cs`.
- `Producer.cs` — file-based C# app using `Confluent.Kafka` + `AvroSerializer<T>`. Emits to `orders` and `order-items`, both keyed by `OrderId` so the topics are co-partitioned for the downstream join.
- `LoyaltyApp.cs` — file-based C# app using `Streamiz.Kafka.Net` + `SchemaAvroSerDes<T>`. The full topology is one DSL chain; each operator carries a one-line comment.
- `LoyaltyConsumer.cs` — file-based C# app using `KafkaFlow.Microsoft.DependencyInjection` + `KafkaFlow.Serializer.SchemaRegistry.ConfluentAvro`. Subscribes to `customer-loyalty-upgraded` with `AddSchemaRegistryAvroDeserializer()` + `AddTypedHandlers`; the handler logs each upgrade. KafkaFlow's `SchemaRegistryTypeResolver` resolves the message type by fully-qualified `<namespace>.<name>` from the Avro schema — so the inlined `Contracts.CustomerLoyaltyUpgraded` class must keep that exact name to be discoverable.
- `schemas/{order,order-item,customer-loyalty-upgraded}.avsc` — source of truth for every registered schema. The AppHost reads these at start and writes the wrapped payloads into `.tmp-schema-payloads/` for the sidecar to POST.
- `generated/{Order,OrderItem,CustomerLoyaltyUpgraded}.cs` — reference copy of the Avro classes (manually authored, mirrors what `avrogen` would emit). The runtime uses the inlined copy at the bottom of `Producer.cs` / `LoyaltyApp.cs`; this folder is the diff target when a schema changes.

## References

- Talk: [dry-run/STORY.md §13 — Stream Processing with Streamiz](../../STORY.md)
- Canonical: [src/11-streamiz/README.md](../../../../src/11-streamiz/README.md)
- [Streamiz documentation](https://lgouellec.github.io/streamiz/)
- [Streamiz on GitHub (LGouellec/streamiz)](https://github.com/LGouellec/streamiz)
- [`Streamiz.Kafka.Net` on NuGet](https://www.nuget.org/packages/Streamiz.Kafka.Net)
- [`Streamiz.Kafka.Net.SchemaRegistry.SerDes.Avro` on NuGet](https://www.nuget.org/packages/Streamiz.Kafka.Net.SchemaRegistry.SerDes.Avro)
- [Kafka Streams DSL — Stateful Operations](https://kafka.apache.org/documentation/streams/developer-guide/dsl-api.html#stateful-transformations) (mental model; Streamiz mirrors this API)
- [Confluent Schema Registry — REST API reference](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [Apache Avro — Specification](https://avro.apache.org/docs/current/specification/)
