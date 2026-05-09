# 02 — Producer / Consumer with KafkaFlow

**Aspire stack:** Kafka (Redpanda) + Aspire Dashboard.

The same hello-world pipeline as example 01, rebuilt on top of KafkaFlow — a higher-level .NET framework that wraps `Confluent.Kafka` with DI-friendly registration, a middleware pipeline, typed message handlers, and a small worker model. The point isn't "KafkaFlow vs. Confluent.Kafka" as a religious choice; it's to show what you get when you trade the bare client for a framework, and what you give up.

## What this example is about

- Replace the manual `ProducerBuilder` / `consumer.Consume(ct)` loop with KafkaFlow's hosted bus — `AddKafka(...)` in DI, `bus.StartAsync()` lifecycle, and a `BackgroundService` driving the producer.
- Introduce typed payloads (`HelloMessage` record) and a JSON serializer middleware, so producer and consumer agree on a schema in code rather than ad-hoc strings. Schema-Registry-backed evolution lands in example 04.
- Surface the new vocabulary KafkaFlow brings: middlewares, `IMessageHandler<T>`, `IProducerAccessor`, `WithBufferSize`, `WithWorkersCount`. Each of these maps onto something Confluent.Kafka already has — KafkaFlow just makes it declarative.

> Forward reference: deep OpenTelemetry instrumentation across producer/consumer is **example 03**. KafkaFlow ships an OTel integration; we mention it here but don't wire it up.

## Patterns demonstrated

### Declarative config via DI

```csharp
builder.Services.AddKafka(kafka => kafka
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .CreateTopicIfNotExists("hello-world", numberOfPartitions: 1, replicationFactor: 1)
        .AddProducer("hello-world-producer", p => p
            .DefaultTopic("hello-world")
            .WithAcks(Acks.All)
            .WithLingerMs(5)
            .AddMiddlewares(m => m.AddSerializer<JsonCoreSerializer>()))));
```

Same broker, same `Acks.All` + `LingerMs` from example 01 — but registered against the DI container and started/stopped through `bus.StartAsync()` / `StopAsync()`. `WithProducerConfig(...)` is the escape hatch back to the raw `ProducerConfig` for knobs without first-class fluent equivalents (here: `BatchSize`, `BatchNumMessages`, `CompressionType`, `EnableIdempotence`).

### Typed handler on the consumer

No more pumping `ConsumeResult<string,string>` and parsing values by hand. A serializer middleware deserializes each record into `HelloMessage`, and KafkaFlow dispatches it to an `IMessageHandler<HelloMessage>`:

```csharp
public sealed class HelloMessageHandler(ILogger<HelloMessageHandler> log)
    : IMessageHandler<HelloMessage>
{
    public Task Handle(IMessageContext context, HelloMessage message) { ... }
}
```

The consume-loop machinery (poll, deserialize, dispatch, commit) is invisible from your code — KafkaFlow runs it for you in a worker.

### Buffer + workers — KafkaFlow's parallelism on top of Kafka's

```csharp
.WithBufferSize(100)
.WithWorkersCount(1)
```

KafkaFlow prefetches up to `BufferSize` records from the partitions assigned to this consumer instance into an in-memory ring buffer, then dispatches them to `WorkersCount` worker tasks. **This is parallelism on top of Kafka's partitioning model, not in place of it** — workers within a single consumer can process different partitions in parallel, but the unit of horizontal scale is still partitions across consumer instances. Per-key ordering is preserved within a partition.

### Producer abstraction via `IProducerAccessor`

```csharp
var producer = producers["hello-world-producer"];
var result = await producer.ProduceAsync(key, msg);
```

Lookup by the registered name. Underneath, this is still the same Confluent.Kafka producer with the same `Produce` / `ProduceAsync` semantics from example 01 — including the librdkafka background I/O thread, batching, and the `Acks` ladder. The mental model from example 01 still applies; only the surface API is friendlier.

### Topic auto-provisioning

`CreateTopicIfNotExists("hello-world", numberOfPartitions: 1, replicationFactor: 1)` creates the topic at startup if it's missing. Convenient for demos and dev. In production you almost never want apps creating their own topics — partition count, retention, and replication policy belong in topic-design (example 05) and infra-as-code, not in app startup.

## Anti-patterns and pitfalls

- **Forgetting `#:property JsonSerializerIsReflectionEnabledByDefault=true`** on file-based C# apps. `JsonCoreSerializer` uses `System.Text.Json` reflection by default; without this property the file-based runtime trims it and serialization fails at runtime, not at build. Both `Producer.cs` and `Consumer.cs` set it.
- **Treating `WithWorkersCount` as a way to scale past your partition count.** Workers share the partitions assigned to one consumer instance — increasing workers does *not* let you read a single partition in parallel. To scale further, add partitions and more consumer instances.
- **Singleton handler with per-message state.** `WithHandlerLifetime(InstanceLifetime.Singleton)` is the right default for stateless handlers but a footgun if the handler holds mutable state — handlers run concurrently across workers.
- **Letting apps create production topics.** `CreateTopicIfNotExists` at app startup means partition count / replication / retention are quietly decided by whichever app boots first. Move topic provisioning to infra (Terraform, `kafka-topics`, Confluent control plane) before production.
- **Mismatched `bus` lifecycle.** `StartAsync` after `Build()`, `StopAsync` in a `finally` so a crash in `RunAsync` still drains the bus. Skipping `StopAsync` is the KafkaFlow equivalent of "no `Flush` on shutdown" from example 01 — same data-loss class of bug.
- **Mixing raw Confluent.Kafka producers/consumers with KafkaFlow in the same app.** Two parallel lifecycle and telemetry stories. Pick one per app.

## Illustrative code snippets

> Specs, not finished code — the actual project lives next to this README.

```csharp
// producer registration with the durability + batching knobs from example 01
.AddProducer("hello-world-producer", p => p
    .DefaultTopic("hello-world")
    .WithAcks(Acks.All)
    .WithLingerMs(5)
    .WithProducerConfig(new ProducerConfig
    {
        BatchSize         = 1_048_576,
        BatchNumMessages  = 10_000,
        CompressionType   = CompressionType.Lz4,
        EnableIdempotence = true,
    })
    .AddMiddlewares(m => m.AddSerializer<JsonCoreSerializer>()))
```

```csharp
// consumer with typed handler dispatch
.AddConsumer(c => c
    .Topic("hello-world")
    .WithGroupId("hello-world-consumer")
    .WithBufferSize(100)
    .WithWorkersCount(1)
    .WithAutoOffsetReset(AutoOffsetReset.Earliest)
    .AddMiddlewares(m => m
        .AddSingleTypeDeserializer<HelloMessage, JsonCoreDeserializer>()
        .AddTypedHandlers(h => h
            .WithHandlerLifetime(InstanceLifetime.Singleton)
            .AddHandler<HelloMessageHandler>())))
```

```csharp
// bus lifecycle paired with the host
var app = builder.Build();
var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();
try     { await app.RunAsync(); }
finally { await bus.StopAsync(); }   // drains producers, stops consumers
```

| What changed from example 01 | Implication |
|---|---|
| `ProducerBuilder` → `AddProducer(...)` in DI | Producer is a configured, named singleton; resolved via `IProducerAccessor`. |
| Manual consume loop → `IMessageHandler<T>` | Poll, deserialize, dispatch, commit all live inside KafkaFlow. |
| `string` payloads → typed `HelloMessage` + JSON middleware | Schema lives in code; example 04 introduces Schema Registry. |
| `producer.Flush()` on shutdown → `await bus.StopAsync()` | KafkaFlow drains producers and stops consumers as part of bus shutdown. |
| Two console programs → DI host + `BackgroundService` | Same Aspire orchestration, conventional .NET hosting. |

## References

- [KafkaFlow documentation](https://farfetch.github.io/kafkaflow/)
- [KafkaFlow on GitHub](https://github.com/Farfetch/kafkaflow)
- [Confluent.Kafka .NET client docs](https://docs.confluent.io/kafka-clients/dotnet/current/overview.html) — KafkaFlow wraps it; the producer/consumer config knobs map directly.
