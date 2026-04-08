# Producer & Consumer — Confluent.Kafka and KafkaFlow

## Part 1: Confluent.Kafka (Low-Level)

### Minimal API Endpoint — Producing Events (`ProducerApi/Program.cs`)

```csharp
app.MapPost("/customers/{id}/upgrade", async (
    string id,
    IProducer<string, string> producer) =>
{
    var @event = new
    {
        CustomerId = id,
        UpgradedAt = DateTimeOffset.UtcNow,
        Tier = "Premium"
    };

    var result = await producer.ProduceAsync("customer-upgraded-v1", new Message<string, string>
    {
        Key = id,
        Value = JsonSerializer.Serialize(@event)
    });

    return Results.Ok(new
    {
        Topic = result.Topic,
        Partition = result.Partition.Value,
        Offset = result.Offset.Value
    });
});
```

### Background Service — Consuming Events (`ConsumerWorker/CustomerEventsConsumer.cs`)

```csharp
public class CustomerEventsConsumer(
    IConsumer<string, string> consumer,
    ILogger<CustomerEventsConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            logger.LogInformation(
                "Received event — Key: {Key}, Partition: {Partition}, Offset: {Offset}",
                result.Message.Key,
                result.Partition.Value,
                result.Offset.Value);

            // Process the event
            var payload = JsonSerializer.Deserialize<JsonElement>(result.Message.Value);
            logger.LogInformation("Customer {Id} upgraded to {Tier}",
                payload.GetProperty("CustomerId").GetString(),
                payload.GetProperty("Tier").GetString());

            // Manual commit — we control when the offset is stored
            consumer.Commit(result);
        }

        consumer.Close();
    }
}
```

> **Key points to highlight during the demo:**
> - The **key** (`id`) determines the partition — same customer always goes to the same partition → ordering per customer
> - `EnableAutoCommit = false` (from Aspire setup) + `consumer.Commit(result)` = **at-least-once** delivery
> - The consumer is single-threaded per instance — scaling happens via more instances (up to partition count)

---

## Part 2: KafkaFlow (High-Level)

KafkaFlow replaces manual consumer loops with a middleware pipeline and message handlers.

### AppHost — No changes needed

The Aspire AppHost stays the same. KafkaFlow is a library concern inside the consumer/producer projects.

### Producer API with KafkaFlow (`ProducerApi/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .AddCluster(cluster => cluster
        .WithBrokers(new[] { builder.Configuration.GetConnectionString("kafka")! })
        .CreateTopicIfNotExists("customer-upgraded-v1", numberOfPartitions: 3, replicationFactor: 1)
        .AddProducer("customer-events", producer => producer
            .DefaultTopic("customer-upgraded-v1")
            .AddMiddlewares(m => m.AddSerializer<JsonCoreSerializer>())
        )
    )
);

var app = builder.Build();

app.MapPost("/customers/{id}/upgrade", async (
    string id,
    IProducerAccessor producerAccessor) =>
{
    var producer = producerAccessor.GetProducer("customer-events");

    await producer.ProduceAsync(
        messageKey: id,
        messageValue: new CustomerUpgraded(id, DateTimeOffset.UtcNow, "Premium"));

    return Results.Accepted();
});

app.Run();

public record CustomerUpgraded(string CustomerId, DateTimeOffset UpgradedAt, string Tier);
```

### Consumer Worker with KafkaFlow (`ConsumerWorker/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .AddCluster(cluster => cluster
        .WithBrokers(new[] { builder.Configuration.GetConnectionString("kafka")! })
        .AddConsumer(consumer => consumer
            .Topic("customer-upgraded-v1")
            .WithGroupId("customer-events-group")
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .WithBufferSize(100)
            .WithWorkersCount(3)
            .AddMiddlewares(m => m
                .AddDeserializer<JsonCoreDeserializer>()
                .AddTypedHandlers(h => h.AddHandler<CustomerUpgradedHandler>())
            )
        )
    )
);

var app = builder.Build();
app.Run();
```

### Message Handler (`ConsumerWorker/CustomerUpgradedHandler.cs`)

```csharp
public class CustomerUpgradedHandler(
    ILogger<CustomerUpgradedHandler> logger) : IMessageHandler<CustomerUpgraded>
{
    public Task Handle(IMessageContext context, CustomerUpgraded message)
    {
        logger.LogInformation(
            "Customer {Id} upgraded to {Tier} — Partition: {Partition}, Offset: {Offset}",
            message.CustomerId,
            message.Tier,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset);

        return Task.CompletedTask;
    }
}
```

### NuGet Packages (KafkaFlow)

```xml
<PackageReference Include="KafkaFlow" Version="3.1.0" />
<PackageReference Include="KafkaFlow.Serializer.JsonCore" Version="3.1.0" />
<PackageReference Include="KafkaFlow.Microsoft.DependencyInjection" Version="3.1.0" />
```

---

## Confluent.Kafka vs KafkaFlow — Side by Side

| Aspect | Confluent.Kafka | KafkaFlow |
|--------|----------------|-----------|
| Consumer loop | Manual `while` + `Consume()` | Framework-managed, handler-based |
| Serialization | Manual `JsonSerializer` calls | Middleware pipeline |
| Parallelism | One thread per consumer instance | `WithWorkersCount(N)` within one instance |
| Topic creation | External / admin client | `CreateTopicIfNotExists` built-in |
| Learning curve | Lower (closer to Kafka concepts) | Higher (framework conventions) |
| Control | Full | Trade control for convenience |
