# 01 — Producer / Consumer with Confluent.Kafka

**Aspire stack:** Kafka (Redpanda) + Aspire Dashboard.

The foundational example: a single-process producer and a single-process consumer talking to one Kafka broker through the official `Confluent.Kafka` (librdkafka) client. Everything later in the talk builds on the mental model established here — the in-process queue, the background I/O thread, delivery semantics, and the difference between *enqueueing* a message and *delivering* it.

## What this example is about

- Show that `Produce` and `ProduceAsync` look interchangeable but encode very different choices about throughput, observability, and where errors surface.
- Make the producer's hidden machinery visible: every `Produce` call enqueues a message into librdkafka's in-process queue, then a dedicated background thread batches and ships those messages to the broker on its own schedule.
- Establish the durability vocabulary — `Acks`, `EnableIdempotence`, `LingerMs`, `BatchSize`, `Flush` — that examples 02 (KafkaFlow) and 03 (consumer groups) extend rather than re-explain.

> Forward references: idempotency, dead-letter handling, and consumer-side reliability (auto-commit pitfalls, retry policies) land in **example 06** and **example 07**. This example deliberately uses the simplest at-least-once consume-and-commit loop.

## Patterns demonstrated

### Two ways to produce, one underlying pipeline

`Produce` is fire-and-forget: it enqueues and returns `void`, exposing the outcome via an optional `Action<DeliveryReport<TKey,TValue>>` callback. `ProduceAsync` enqueues the same way, allocates a `TaskCompletionSource`, and returns a `Task<DeliveryResult<TKey,TValue>>` you `await`. The transmission path is identical — only the observation mechanism differs.

| Choice | Trade-off |
|---|---|
| `Produce` + callback | High throughput, no per-message Task allocation; outcomes observed asynchronously on the librdkafka poll thread. |
| `await ProduceAsync` | Linear async flow, per-message confirmation; `await`-per-message in a tight loop is roughly two orders of magnitude slower. |

### Background batching, not synchronous send

`Produce` does not call the network. A dedicated I/O thread inside the producer instance continuously drains the queue and flushes batches whenever any of these trip:

- `LingerMs` elapses since the first un-flushed message in a partition's batch.
- `BatchSize` (bytes) is reached for that partition.
- `BatchNumMessages` is reached for that partition.
- The producer is being flushed or disposed.

`Flush` is a *drain barrier*, not a transmission trigger: it cuts pending linger short, waits for in-flight messages to settle, and is the only correct pre-shutdown discipline.

### Mental model

> `Produce` is mailing a letter into a box that a postman empties every 5 ms. `Flush` is walking up to the postman and saying "don't leave until the box is empty and you've heard back from every recipient." `ProduceAsync` is "stand here until *this specific letter* is acknowledged."

### Acks and the durability ladder

- `Acks.None` — broker never confirms. Loss on every failure mode. Useful only for metrics-class data.
- `Acks.Leader` — leader writes its log and acks. Loss window if the leader dies before followers replicate.
- `Acks.All` — leader waits for all in-sync replicas; combined with `min.insync.replicas ≥ 2` and `replication.factor ≥ 3`, no committed-message loss on single-broker failure.

`EnableIdempotence = true` (default in Confluent.Kafka 2.x) requires `Acks.All` and gives no-duplicate retries within a producer session.

### At-least-once consume-and-commit

The consumer subscribes, polls in a loop, processes the record, *then* commits the offset. This is the simplest correctness-preserving order: a crash between processing and commit causes a re-read, never a skip. Auto-commit and the failure modes around it are unpacked in example 06.

## Anti-patterns and pitfalls

- **`Flush` after every `Produce`.** Defeats batching, drops throughput by ~100×. If you need per-message synchrony, `await ProduceAsync` instead.
- **Trusting `Acks.All` without checking `min.insync.replicas`.** If `min.insync.replicas = 1`, "all in-sync replicas" can be just the leader, collapsing `Acks.All` to `Acks.Leader` semantically. This is a topic/broker setting the producer cannot see.
- **Ignoring delivery callbacks.** Without them you have no idea what was actually delivered. With `Produce`, that's silent loss; with `ProduceAsync` not awaited, same thing.
- **No `Flush` on shutdown.** The in-process queue is in-memory only. A graceful exit without `Flush` will drop everything pending, regardless of `Acks` setting. Idempotence does not save messages that never reached a broker.
- **Auto-committing the consumer.** Default `EnableAutoCommit = true` commits on a timer, not on processing success — covered in example 06.
- **One producer per request, or one per call.** The producer is thread-safe and expensive to build. One per app, shared by all callers.

## Illustrative code snippets

> Specs, not finished code — the actual project lives next to this README.

```text
   your thread                       librdkafka background thread
   ──────────                        ────────────────────────────
   Produce() ─► [queue]              loop forever:
   Produce() ─► [queue]                ├─ pull from [queue]
   Produce() ─► [queue]                ├─ group by partition leader
                                       ├─ when LingerMs elapsed OR batch full → send
                                       └─ on broker ack: fire callback / TCS
```

```csharp
var config = new ProducerConfig
{
    BootstrapServers = bootstrap,

    Acks = Acks.All,           // alt: Acks.Leader (faster, leader-failover loss window)
    EnableIdempotence = true,  // requires Acks.All

    LingerMs = 5,
    BatchSize = 1_048_576,     // 1 MiB
    BatchNumMessages = 10_000,
};
```

```csharp
// Throughput path — fire and observe via callback
producer.Produce(topic, new Message<string,string> { Key = key, Value = value },
    report =>
    {
        if (report.Error.IsError) { /* log, DLT, alert — see example 07 */ }
    });

// Synchronous-shaped path — per-message confirmation
var result = await producer.ProduceAsync(topic,
    new Message<string,string> { Key = key, Value = value }, ct);
```

```csharp
// Mandatory pre-shutdown drain — without this the in-memory queue is lost
producer.Flush(TimeSpan.FromSeconds(5));
```

## References

- [Confluent.Kafka .NET client docs](https://docs.confluent.io/kafka-clients/dotnet/current/overview.html)
- [`librdkafka` configuration reference](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
- [Apache Kafka producer configuration reference](https://kafka.apache.org/documentation/#producerconfigs)
