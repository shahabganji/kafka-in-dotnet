# Stream Processing with Streamiz

## What is Streamiz?

Streamiz is the .NET equivalent of **Kafka Streams** (Java). It lets you build stateful, real-time stream processing applications — filtering, transforming, aggregating, joining, and windowing — without an external processing framework. The processing topology runs inside your .NET app, using Kafka itself for state storage and fault tolerance.

## When to use Streamiz over Confluent.Kafka / KafkaFlow

| Scenario | Use |
|----------|-----|
| Consume → process → commit | Confluent.Kafka / KafkaFlow |
| Consume → transform → produce to another topic | Confluent.Kafka / KafkaFlow |
| Real-time aggregation (e.g., count upgrades per hour) | **Streamiz** |
| Join two topics (e.g., customers + orders) | **Streamiz** |
| Windowed computations (tumbling, hopping, sliding) | **Streamiz** |

## Aspire Setup (`AppHost/Program.cs`)

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithKafkaUI();

builder.AddProject<Projects.StreamProcessor>("stream-processor")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
```

## Example 1: Stateless — Filter and Transform

Filter `customer-upgraded-v1` events to only Premium tier and produce enriched records to a downstream topic.

### Stream Topology (`StreamProcessor/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

var config = new StreamConfig
{
    ApplicationId = "customer-upgrade-processor",
    BootstrapServers = builder.Configuration.GetConnectionString("kafka")!,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    SchemaRegistryUrl = "http://localhost:8081"
};

var streamBuilder = new StreamBuilder();

streamBuilder
    .Stream<string, string>("customer-upgraded-v1")
    .Filter((key, value) =>
    {
        var json = JsonSerializer.Deserialize<JsonElement>(value);
        return json.GetProperty("Tier").GetString() == "Premium";
    })
    .MapValues(value =>
    {
        var json = JsonSerializer.Deserialize<JsonElement>(value);
        return JsonSerializer.Serialize(new
        {
            CustomerId = json.GetProperty("CustomerId").GetString(),
            UpgradedAt = json.GetProperty("UpgradedAt").GetString(),
            Tier = json.GetProperty("Tier").GetString(),
            ProcessedAt = DateTimeOffset.UtcNow
        });
    })
    .To("customer-upgraded-premium-v1");

var topology = streamBuilder.Build();
var stream = new KafkaStream(topology, config);

await stream.StartAsync();

await Host.CreateDefaultBuilder(args)
    .Build()
    .RunAsync();

stream.Dispose();
```

## Example 2: Stateful — Count Upgrades per Hour (Windowed Aggregation)

Count how many customers upgraded per hour, using a tumbling window.

### Stream Topology (`StreamProcessor/UpgradeCounterProgram.cs`)

```csharp
var config = new StreamConfig
{
    ApplicationId = "upgrade-counter",
    BootstrapServers = builder.Configuration.GetConnectionString("kafka")!,
    AutoOffsetReset = AutoOffsetReset.Earliest
};

var streamBuilder = new StreamBuilder();

streamBuilder
    .Stream<string, string>("customer-upgraded-v1")
    .GroupBy((key, value) =>
    {
        var json = JsonSerializer.Deserialize<JsonElement>(value);
        return json.GetProperty("Tier").GetString()!;
    })
    .WindowedBy(TumblingWindowOptions.Of(TimeSpan.FromHours(1)))
    .Count(InMemory.As<Windowed<string>, long>("upgrade-counts"))
    .ToStream()
    .MapValues((key, count) => JsonSerializer.Serialize(new
    {
        Tier = key.Key,
        WindowStart = key.Window.StartTime,
        WindowEnd = key.Window.EndTime,
        Count = count
    }))
    .To("upgrade-counts-v1");

var topology = streamBuilder.Build();
var stream = new KafkaStream(topology, config);

await stream.StartAsync();
```

> **Output on `upgrade-counts-v1`:**
> ```json
> { "Tier": "Premium", "WindowStart": "2026-04-08T10:00:00Z", "WindowEnd": "2026-04-08T11:00:00Z", "Count": 42 }
> ```

## Example 3: Stateful — Join Customers with Orders

Join `customer-upgraded-v1` with `order-placed-v1` on customer ID to produce enriched order events.

### Stream Topology

```csharp
var streamBuilder = new StreamBuilder();

// Customer upgrades as a KTable (compacted, latest per key)
var upgrades = streamBuilder
    .Table<string, string>("customer-upgraded-v1",
        InMemory.As<string, string>("customer-upgrades-store"));

// Orders as a stream
var orders = streamBuilder
    .Stream<string, string>("order-placed-v1");

// Join: enrich each order with the customer's tier
orders
    .Join(upgrades, (order, upgrade) =>
    {
        var orderJson = JsonSerializer.Deserialize<JsonElement>(order);
        var upgradeJson = JsonSerializer.Deserialize<JsonElement>(upgrade);

        return JsonSerializer.Serialize(new
        {
            OrderId = orderJson.GetProperty("OrderId").GetString(),
            CustomerId = orderJson.GetProperty("CustomerId").GetString(),
            Amount = orderJson.GetProperty("Amount").GetDecimal(),
            CustomerTier = upgradeJson.GetProperty("Tier").GetString()
        });
    })
    .To("order-enriched-v1");

var topology = streamBuilder.Build();
var stream = new KafkaStream(topology, config);

await stream.StartAsync();
```

## NuGet Packages

```xml
<PackageReference Include="Streamiz.Kafka.Net" Version="1.6.0" />
```

## Key Concepts

- **Topology:** A directed graph of stream processors (source → transform → sink)
- **KStream:** An unbounded stream of records (events) — every record matters
- **KTable:** A changelog stream — only the latest value per key matters (compacted)
- **State stores:** Local storage (RocksDB or in-memory) for aggregations and joins, backed by Kafka changelog topics for fault tolerance
- **Windowing:** Group events by time (tumbling, hopping, sliding) for time-based aggregations
- **Exactly-once:** Streamiz supports exactly-once semantics via Kafka transactions under the hood

## When NOT to use Streamiz

- Simple consume-process-commit → use Confluent.Kafka or KafkaFlow
- You need complex event processing with external state (databases) → use a consumer + your own logic
- Your team is not ready for the mental model of stream topologies → start simpler, adopt later
