# Compacted Topics — Reference Data & Replay

## What is a Compacted Topic?

In a regular Kafka topic, old records are deleted based on **time** or **size** retention policies. In a **compacted topic**, Kafka keeps only the **latest value per key**. Older records with the same key are removed during a background compaction process.

Think of it as a **distributed key-value store** backed by Kafka:
- Every record is an upsert (insert or update)
- A `null` value is a **tombstone** — it deletes the key after compaction
- New consumers always get the full current state, not just new events

## When to Use Compacted Topics

| Use Case | Example |
|----------|---------|
| Reference / lookup data | Customer profiles, product catalog, pricing tiers |
| Configuration distribution | Feature flags, rate limits pushed to all services |
| Materialized views | Latest state of an entity, read by multiple consumers |
| Cache warming | New service instance subscribes and gets full current state |

## The Key Benefit: New Consumers Get Full State

With a **regular topic** (retention = 7 days):
- A new consumer deployed today only sees events from the last 7 days
- Historical records are gone — you've lost the full picture

With a **compacted topic**:
- A new consumer reads from the beginning and gets the **latest value for every key that ever existed**
- It's like getting a full database snapshot, delivered as a stream

```
Regular topic (7-day retention):
  Day 1: Key=42 → {Tier: "Basic"}       ← GONE (older than 7 days)
  Day 3: Key=42 → {Tier: "Standard"}    ← GONE
  Day 8: Key=42 → {Tier: "Premium"}     ← Still here (within retention)

Compacted topic:
  Key=42 → {Tier: "Premium"}            ← Latest value kept forever
  Key=99 → {Tier: "Basic"}              ← Latest value kept forever
  Key=17 → null (tombstone)             ← Key deleted after compaction
```

## Aspire Setup (`AppHost/Program.cs`)

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithKafkaUI();

builder.AddProject<Projects.ProfilePublisher>("profile-publisher")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.AddProject<Projects.ProfileConsumer>("profile-consumer")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
```

## Creating a Compacted Topic (`Shared/KafkaAdminExtensions.cs`)

Compacted topics must be created with `cleanup.policy=compact`. This is a topic-level config, not a producer/consumer setting.

```csharp
public static class KafkaAdminExtensions
{
    public static async Task EnsureCompactedTopicAsync(
        this IAdminClient adminClient,
        string topicName,
        int numPartitions = 3)
    {
        try
        {
            await adminClient.CreateTopicsAsync(new[]
            {
                new TopicSpecification
                {
                    Name = topicName,
                    NumPartitions = numPartitions,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string>
                    {
                        // This is the key setting — keep latest per key
                        ["cleanup.policy"] = "compact",

                        // Min time before a record is eligible for compaction
                        ["min.compaction.lag.ms"] = "0",

                        // Delete tombstones after 24 hours
                        ["delete.retention.ms"] = "86400000"
                    }
                }
            });
        }
        catch (CreateTopicsException ex)
            when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // Topic already exists — that's fine
        }
    }
}
```

## Producer: Publishing Reference Data (`ProfilePublisher/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "profile-publisher";
    settings.Config.Acks = Acks.All;
});

builder.Services.AddSingleton<IAdminClient>(sp =>
{
    var config = new AdminClientConfig
    {
        BootstrapServers = builder.Configuration.GetConnectionString("kafka")!
    };
    return new AdminClientBuilder(config).Build();
});

var app = builder.Build();

// Ensure the compacted topic exists on startup
var adminClient = app.Services.GetRequiredService<IAdminClient>();
await adminClient.EnsureCompactedTopicAsync("customer-profiles");

// Upsert a customer profile
app.MapPut("/customers/{id}/profile", async (
    string id,
    CustomerProfile profile,
    IProducer<string, string> producer) =>
{
    await producer.ProduceAsync("customer-profiles", new Message<string, string>
    {
        Key = id,  // The key determines which record gets compacted
        Value = JsonSerializer.Serialize(profile)
    });

    return Results.Ok();
});

// Delete a customer profile (tombstone)
app.MapDelete("/customers/{id}/profile", async (
    string id,
    IProducer<string, string> producer) =>
{
    // A null value = tombstone → key will be removed after compaction
    await producer.ProduceAsync("customer-profiles", new Message<string, string>
    {
        Key = id,
        Value = null!
    });

    return Results.NoContent();
});

app.Run();

public record CustomerProfile(string Name, string Email, string Tier, DateTimeOffset UpdatedAt);
```

## Consumer: Building a Local Cache from a Compacted Topic (`ProfileConsumer/CustomerProfileCache.cs`)

This is the key pattern: a new consumer reads the **entire compacted topic from the beginning** to build a full in-memory cache, then continues processing new updates.

```csharp
public class CustomerProfileCache(
    IConsumer<string, string> consumer,
    ILogger<CustomerProfileCache> logger) : BackgroundService
{
    private readonly ConcurrentDictionary<string, CustomerProfile> _cache = new();

    // Other services can query the cache
    public CustomerProfile? GetProfile(string customerId)
        => _cache.GetValueOrDefault(customerId);

    public IReadOnlyDictionary<string, CustomerProfile> GetAll()
        => _cache;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-profiles");

        logger.LogInformation("Starting cache hydration from compacted topic...");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            if (result.Message.Value is null)
            {
                // Tombstone — remove from cache
                _cache.TryRemove(result.Message.Key, out _);
                logger.LogInformation("Removed profile for customer {Key}", result.Message.Key);
            }
            else
            {
                // Upsert into cache
                var profile = JsonSerializer.Deserialize<CustomerProfile>(result.Message.Value)!;
                _cache[result.Message.Key] = profile;
                logger.LogInformation("Cached profile for customer {Key}: {Tier}",
                    result.Message.Key, profile.Tier);
            }

            consumer.Commit(result);
        }

        consumer.Close();
    }
}
```

## Consumer Aspire Wiring (`ProfileConsumer/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddKafkaConsumerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "profile-consumer";
    settings.Config.GroupId = "profile-cache-group";
    // Start from the beginning to load full state
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

builder.Services.AddSingleton<CustomerProfileCache>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<CustomerProfileCache>());

var app = builder.Build();

// Query the local cache (hydrated from the compacted topic)
app.MapGet("/customers/{id}/profile", (
    string id,
    CustomerProfileCache cache) =>
{
    var profile = cache.GetProfile(id);
    return profile is not null ? Results.Ok(profile) : Results.NotFound();
});

app.MapGet("/customers/profiles", (CustomerProfileCache cache) =>
{
    return Results.Ok(cache.GetAll());
});

app.Run();
```

## Replay Scenario: New Service Instance

When a new instance of `ProfileConsumer` starts (new deployment, new replica, or an entirely new service):

1. It sets `AutoOffsetReset = Earliest`
2. Kafka delivers **every record still in the compacted topic** — one per key (latest value)
3. The consumer builds a complete in-memory cache
4. Once caught up, it processes new updates in real-time

No database dump. No API call to fetch all profiles. The topic IS the source of truth.

```
New consumer starts → reads from offset 0:
  Key=42 → {Name: "Shahab", Tier: "Premium"}   ← Latest after compaction
  Key=99 → {Name: "Alice", Tier: "Basic"}      ← Latest after compaction
  Key=17 → (tombstone, skipped)                 ← Was deleted
  ... caught up ...
  Now processing new events in real-time
```

## Compacted vs Regular vs Compacted+Delete

```csharp
// Regular: delete old records after 7 days
["cleanup.policy"] = "delete"
["retention.ms"] = "604800000"

// Compacted: keep latest per key forever
["cleanup.policy"] = "compact"

// Both: keep latest per key, but also delete if older than 30 days
// Useful when you want compaction AND a maximum retention
["cleanup.policy"] = "compact,delete"
["retention.ms"] = "2592000000"
```

## NuGet Packages

```xml
<!-- Same as other samples -->
<PackageReference Include="Aspire.Confluent.Kafka" Version="9.2.0" />
```

## Key Points

- **The key is everything:** compaction works per-key — records without keys cannot be compacted
- **Compaction is async:** it runs in the background; there may be a brief window where older duplicates exist
- **Tombstones have a TTL:** `delete.retention.ms` controls how long tombstones stick around before being removed
- **New consumers = full state:** this is the superpower — no separate mechanism to bootstrap new services
- **Not a database replacement:** great for reference data and caches, but no queries, no indexes, no transactions
