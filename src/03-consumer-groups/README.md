# 03 — Consumer Groups, Partition Assignment, and Rebalancing

**Aspire stack:** Kafka (Redpanda) + Aspire Dashboard.

The first example where the topology actually does work in parallel. We produce orders keyed by customer to a 3-partition topic, then run *two* independent consumer groups: three instances on `Confluent.Kafka` (`orders-confluent`) and two on KafkaFlow (`orders-kafkaflow`). The teaching points are how partitions, consumer instances, and group IDs interact — and what happens at the moment a rebalance fires.

## What this example is about

- Show that a **consumer group** is the unit of isolation: two groups on the same topic each see every message, independently, with their own offsets.
- Show that a **partition** is the unit of parallelism: with 3 partitions and 3 consumer instances in `orders-confluent`, you get a 1:1 perfect balance; with 2 instances in `orders-kafkaflow`, one consumer gets two partitions and the other gets one. Adding a 4th instance to either group buys nothing — the extra consumer would sit idle.
- Make rebalancing visible. The Confluent consumer prints `assigned` / `revoked` lines via the partition-assignment handlers. Kill a replica, restart it, watch the partition map shift live in the logs.
- Re-establish that the topic — and specifically its partition count — is the static contract that everything else in this picture pivots around.

> Back reference: the consume-and-commit loop shape comes from **example 01**. This example expands it from "one consumer" to "many".
>
> Forward reference: commit semantics (auto-commit pitfalls, cooperative-sticky rebalancing, redelivery windows) live in **example 06**. The `EnableAutoCommit = false` + per-message `Commit` choice here is intentionally the most boring shape so the rebalance story carries the demo.

## Patterns demonstrated

### Topic provisioning as a sidecar, not from app code

```csharp
var topicInit = builder.AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
    .WithEntrypoint("/bin/bash")
    .WithArgs("-c",
        "until kafka-topics --bootstrap-server kafka:9093 --list >/dev/null 2>&1; do ...; done && " +
        "kafka-topics --bootstrap-server kafka:9093 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1");
```

Example 02 created its topic via `CreateTopicIfNotExists` in app startup. Here we move it to a one-shot sidecar so partition count is decided once, by infra-shaped code, and consumers `WaitForCompletion(topicInit)`. This shifts the mental model toward "topics are infra," which example 05 (topic design) eventually formalises.

### Keys that actually distribute work

The producer cycles through 18 customers as the message key. Hash partitioning sends each customer's messages to a single partition consistently, but spreads the customer set across all three partitions. That guarantees:

- All three partitions receive traffic.
- Per-customer ordering is preserved (the same partition → the same consumer assignment → in-order processing).
- Every consumer in the group is visibly exercised.

The most common way "consumer groups" demos misfire is using a single fixed key — every message ends up on one partition, only one consumer ever sees traffic, and the audience comes away thinking consumer groups don't actually scale.

### `WithReplicas(N)` for in-group scaling

```csharp
builder.AddCSharpApp("consumer-confluent", "Consumer.Confluent.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit)
    .WithReplicas(3);

builder.AddCSharpApp("consumer-kafkaflow", "Consumer.KafkaFlow.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit)
    .WithReplicas(2);
```

Aspire spawns multiple processes from a single registration. Each replica joins the same consumer group (its `GroupId` is fixed in app code), so Kafka assigns partitions across them. Two registrations, two groups: the perfect-balance case (3 partitions × 3 consumers) and the uneven case (3 × 2).

### The rebalance handlers — Confluent side

```csharp
new ConsumerBuilder<string, string>(config)
    .SetPartitionsAssignedHandler((_, parts) =>
        Console.WriteLine($"[{instance}] assigned: [{string.Join(",", parts.Select(p => "p" + p.Partition.Value))}]"))
    .SetPartitionsRevokedHandler((_, parts) =>
        Console.WriteLine($"[{instance}] revoked: [...]"))
    .Build();
```

These fire on **every** rebalance, including the initial assignment when the consumer first joins the group. The revoke handler runs *before* partitions are actually taken away — that's the right place to flush pending work or commit any uncommitted offsets. The per-message synchronous `Commit(result)` in this example means there's nothing pending here, but production code typically has batched in-flight work to drain.

### The same idea on the KafkaFlow side

KafkaFlow 3.1.0 deliberately abstracts the rebalance protocol away. Its public `IConsumerConfigurationBuilder` doesn't expose `WithPartitionsAssignedHandler` / `WithPartitionsRevokedHandler` — those exist only on the `internal sealed` concrete builder. The framework runs the protocol internally and only surfaces messages to your `IMessageHandler<T>`. If you need the visibility, the only public path is polling `IMessageConsumer.Assignment` from `IConsumerAccessor` in a `BackgroundService`. For the demo, the per-message `partition` field on each handler log line is enough to see the assignment shift across replicas during a rebalance.

### Group isolation in action

`orders-confluent` and `orders-kafkaflow` consume the same `orders` topic with different `GroupId`s. Kafka tracks each group's offsets independently — restart one group and it can rewind without affecting the other. This is the foundation of the "fan-out via consumer groups" pattern that example 11 (event-driven projections) builds on.

## Anti-patterns and pitfalls

- **More consumers than partitions.** Extra replicas sit idle. A 4th `consumer-confluent` here would consume zero messages until one of the others died — partition count is the ceiling.
- **A single producer key.** All traffic lands on one partition; only one consumer ever does work; rebalances look broken because nothing visibly changes.
- **Long work in `Set*PartitionsHandler`.** These run on the consumer's polling thread and block the rebalance protocol. Heavy I/O here can trip `session.timeout.ms` and get the consumer kicked from the group, triggering *another* rebalance. Keep them O(log line).
- **Auto-commit timer + crash window.** With the default 5-second `auto.commit.interval.ms`, a crash leaves up to 5 s of "processed but not committed" messages, which the next consumer will re-read. Example 06 covers this in depth; this example sidesteps it by committing per-message synchronously.
- **Provisioning topics from app startup in production.** Partition count, replication factor, and retention are infra concerns. `CreateTopicIfNotExists` (example 02) is a dev convenience; the sidecar pattern here is one step closer to production.
- **Treating "more consumers" as horizontal scale beyond partition count.** To scale further you have to add partitions — which can break key→partition stability for new messages and is a separate operational call.
- **Stop-the-world rebalancing as the default mental model.** librdkafka 2.10 still defaults to range/eager assignment, which pauses *all* consumers in the group during rebalance. Cooperative-sticky (`partition.assignment.strategy=cooperative-sticky`) is what production should use; example 06 introduces it.

## Illustrative code snippets

> Specs, not finished code — the actual project lives next to this README.

```csharp
// producer — keys distribute across partitions
var customer = customers[counter % customers.Length];
var order = new Order(counter, customer, 10m * (counter + 1));
await producer.ProduceAsync(topic,
    new Message<string, string> { Key = customer, Value = JsonSerializer.Serialize(order) },
    cts.Token);
```

```csharp
// Confluent consumer — at-least-once with per-message manual commit
var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId          = "orders-confluent",
    ClientId         = instance,
    EnableAutoCommit = false,
    AutoOffsetReset  = AutoOffsetReset.Earliest,
};

while (!cts.IsCancellationRequested)
{
    var result = consumer.Consume(cts.Token);
    // ... process ...
    consumer.Commit(result);   // synchronous, per-message — broker round-trip per message
}
```

```csharp
// KafkaFlow consumer — same group concept, different surface
.AddConsumer(consumer => consumer
    .Topic("orders")
    .WithGroupId("orders-kafkaflow")
    .WithName(instance)
    .WithAutoOffsetReset(AutoOffsetReset.Earliest)
    .WithBufferSize(100)
    .WithWorkersCount(1)
    .AddMiddlewares(m => m
        .AddSingleTypeDeserializer<Order, JsonCoreDeserializer>()
        .AddTypedHandlers(h => h.AddHandler<OrderHandler>())))
```

| What you'll see in the logs | Why |
|---|---|
| Each `orders-confluent` instance shows `assigned: [pX]` (one partition each) | 3 partitions × 3 consumers = perfect balance |
| One `orders-kafkaflow` instance handles 2 partitions, the other 1 | 3 partitions × 2 consumers = uneven assignment |
| Killing a `consumer-confluent` replica → survivors log `revoked: [...]` then `assigned: [pX, pY]` | Rebalance redistributes the dead instance's partitions |
| Bringing it back → another rebalance fires; new replica picks up its share | Joining the group is also a rebalance trigger |
| Both groups log every message, independently | `GroupId` is the unit of isolation |

## References

- [Apache Kafka — design: consumer groups & rebalancing](https://kafka.apache.org/documentation/)
- [Confluent.Kafka .NET client docs](https://docs.confluent.io/kafka-clients/dotnet/current/overview.html)
- [librdkafka configuration reference (`partition.assignment.strategy`, `session.timeout.ms`, `auto.commit.interval.ms`)](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
- [KafkaFlow documentation](https://farfetch.github.io/kafkaflow/)
