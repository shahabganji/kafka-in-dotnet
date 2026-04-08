# Reliable Messaging Patterns

## Aspire Setup (`AppHost/Program.cs`)

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithKafkaUI();

var postgres = builder.AddPostgres("postgres")
    .AddDatabase("appdb");

builder.AddProject<Projects.ProducerApi>("producer-api")
    .WithReference(kafka)
    .WithReference(postgres)
    .WaitFor(kafka)
    .WaitFor(postgres);

builder.AddProject<Projects.ConsumerWorker>("consumer-worker")
    .WithReference(kafka)
    .WithReference(postgres)
    .WaitFor(kafka)
    .WaitFor(postgres);

builder.Build().Run();
```

## EF Core DbContext (`Shared/AppDbContext.cs`)

```csharp
public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Customer> Customers => Set<Customer>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.HasKey(m => m.Id);
            e.HasIndex(m => m.PublishedAt).HasFilter("\"PublishedAt\" IS NULL");
        });

        modelBuilder.Entity<ProcessedMessage>(e =>
        {
            e.HasKey(m => m.MessageId);
        });
    }
}
```

## EF Core Migration Setup (`ProducerApi/Program.cs` or `ConsumerWorker/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddNpgsqlDbContext<AppDbContext>("appdb");

// ... other registrations ...

var app = builder.Build();

// Apply migrations on startup
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.MigrateAsync();
}

app.Run();
```

> Generate migrations with:
> ```bash
> dotnet ef migrations add InitialCreate --project Shared --startup-project ProducerApi
> ```

## NuGet Packages

```xml
<!-- Shared project -->
<PackageReference Include="Microsoft.EntityFrameworkCore" Version="9.0.0" />
<PackageReference Include="Npgsql.EntityFrameworkCore.PostgreSQL" Version="9.0.0" />

<!-- ProducerApi / ConsumerWorker -->
<PackageReference Include="Aspire.Npgsql.EntityFrameworkCore.PostgreSQL" Version="9.2.0" />
<PackageReference Include="Aspire.Confluent.Kafka" Version="9.2.0" />
```

---

## 1. Transactional Outbox with EF Core

### The Problem

You save to the database AND publish to Kafka. If the publish fails after the DB commit, you lose the event. If you publish first and the DB fails, you have a phantom event.

### The Solution: Outbox Table

Write the event to an `OutboxMessages` table in the **same DB transaction**, then a background processor publishes to Kafka.

### Outbox Entity (`Shared/OutboxMessage.cs`)

```csharp
public class OutboxMessage
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public string Topic { get; init; } = default!;
    public string Key { get; init; } = default!;
    public string Value { get; init; } = default!;
    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;
    public DateTime? PublishedAt { get; set; }
}
```

### Writing to the Outbox (`ProducerApi/CustomerService.cs`)

```csharp
public class CustomerService(AppDbContext db)
{
    public async Task UpgradeCustomerAsync(string customerId, CancellationToken ct)
    {
        var customer = await db.Customers.FindAsync([customerId], ct)
            ?? throw new InvalidOperationException("Customer not found");

        customer.Tier = "Premium";
        customer.UpgradedAt = DateTimeOffset.UtcNow;

        // Write the event to the outbox in the SAME transaction
        db.OutboxMessages.Add(new OutboxMessage
        {
            Topic = "customer-upgraded-v1",
            Key = customerId,
            Value = JsonSerializer.Serialize(new
            {
                customer.CustomerId,
                customer.UpgradedAt,
                customer.Tier
            })
        });

        await db.SaveChangesAsync(ct); // Single atomic transaction
    }
}
```

### Outbox Processor — Aspire Wiring (`ProducerApi/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddNpgsqlDbContext<AppDbContext>("appdb");

builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "outbox-processor";
    settings.Config.Acks = Acks.All;
});

builder.Services.AddScoped<CustomerService>();
builder.Services.AddHostedService<OutboxProcessor>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.MigrateAsync();
}

app.MapPost("/customers/{id}/upgrade", async (
    string id,
    CustomerService service,
    CancellationToken ct) =>
{
    await service.UpgradeCustomerAsync(id, ct);
    return Results.Accepted();
});

app.Run();
```

### Outbox Processor (`ProducerApi/OutboxProcessor.cs`)

```csharp
public class OutboxProcessor(
    IServiceScopeFactory scopeFactory,
    IProducer<string, string> producer,
    ILogger<OutboxProcessor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var messages = await db.OutboxMessages
                .Where(m => m.PublishedAt == null)
                .OrderBy(m => m.CreatedAt)
                .Take(100)
                .ToListAsync(stoppingToken);

            foreach (var message in messages)
            {
                try
                {
                    await producer.ProduceAsync(message.Topic, new Message<string, string>
                    {
                        Key = message.Key,
                        Value = message.Value
                    }, stoppingToken);

                    message.PublishedAt = DateTime.UtcNow;
                }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Failed to publish outbox message {Id}", message.Id);
                    break; // Preserve ordering — retry on next cycle
                }
            }

            await db.SaveChangesAsync(stoppingToken);
            await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
        }
    }
}
```

---

## 2. Idempotent Consumer

### The Problem

At-least-once delivery means your consumer may receive the same message more than once (e.g., after a rebalance before the offset was committed).

### The Solution: Track Processed Message IDs

### Processed Message Entity (`Shared/ProcessedMessage.cs`)

```csharp
public class ProcessedMessage
{
    public string MessageId { get; init; } = default!;
    public DateTime ProcessedAt { get; init; } = DateTime.UtcNow;
}
```

### Consumer Worker — Aspire Wiring (`ConsumerWorker/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.AddNpgsqlDbContext<AppDbContext>("appdb");

builder.AddKafkaConsumerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "consumer-worker";
    settings.Config.GroupId = "customer-events-group";
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

builder.Services.AddHostedService<IdempotentCustomerEventsConsumer>();

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    await db.Database.MigrateAsync();
}

app.Run();
```

### Idempotent Consumer (`ConsumerWorker/IdempotentCustomerEventsConsumer.cs`)

```csharp
public class IdempotentCustomerEventsConsumer(
    IConsumer<string, string> consumer,
    IServiceScopeFactory scopeFactory,
    ILogger<IdempotentCustomerEventsConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            using var scope = scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            // Build a unique message ID from topic + partition + offset
            var messageId = $"{result.Topic}-{result.Partition.Value}-{result.Offset.Value}";

            if (await db.ProcessedMessages.AnyAsync(m => m.MessageId == messageId, stoppingToken))
            {
                logger.LogInformation("Skipping duplicate message {MessageId}", messageId);
                consumer.Commit(result);
                continue;
            }

            // Process the event
            logger.LogInformation("Processing message {MessageId}", messageId);
            // ... business logic ...

            // Mark as processed
            db.ProcessedMessages.Add(new ProcessedMessage { MessageId = messageId });
            await db.SaveChangesAsync(stoppingToken);

            consumer.Commit(result);
        }

        consumer.Close();
    }
}
```

> **Tip:** Where possible, design your business logic to be **naturally idempotent** (e.g., "set tier to Premium" instead of "increment tier") so the deduplication table becomes a safety net, not a requirement.

---

## 3. Dead-Letter Topic (DLT)

### The Problem

A poison message (malformed, triggers a bug) will block the consumer in an infinite retry loop.

### The Solution: Route to a DLT After N Retries

### Consumer Worker with DLT — Aspire Wiring (`ConsumerWorker/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.AddKafkaConsumerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "consumer-worker";
    settings.Config.GroupId = "customer-events-group";
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

// A separate producer for dead-letter messages
builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "consumer-worker-dlt";
    settings.Config.Acks = Acks.All;
});

builder.Services.AddHostedService<ResilientConsumer>();

var app = builder.Build();
app.Run();
```

### Resilient Consumer (`ConsumerWorker/ResilientConsumer.cs`)

```csharp
public class ResilientConsumer(
    IConsumer<string, string> consumer,
    IProducer<string, string> dlqProducer,
    ILogger<ResilientConsumer> logger) : BackgroundService
{
    private const int MaxRetries = 3;
    private const string DeadLetterTopic = "customer-upgraded-v1-dlt";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);
            var attempt = 0;
            var success = false;

            while (attempt < MaxRetries && !success)
            {
                try
                {
                    attempt++;
                    ProcessMessage(result);
                    success = true;
                }
                catch (Exception ex)
                {
                    logger.LogWarning(ex,
                        "Processing attempt {Attempt}/{Max} failed for offset {Offset}",
                        attempt, MaxRetries, result.Offset.Value);

                    if (attempt < MaxRetries)
                        await Task.Delay(TimeSpan.FromSeconds(Math.Pow(2, attempt)), stoppingToken);
                }
            }

            if (!success)
            {
                logger.LogError("Sending message at offset {Offset} to DLT", result.Offset.Value);

                await dlqProducer.ProduceAsync(DeadLetterTopic, new Message<string, string>
                {
                    Key = result.Message.Key,
                    Value = result.Message.Value,
                    Headers = new Headers
                    {
                        { "original-topic", Encoding.UTF8.GetBytes(result.Topic) },
                        { "original-partition", Encoding.UTF8.GetBytes(result.Partition.Value.ToString()) },
                        { "original-offset", Encoding.UTF8.GetBytes(result.Offset.Value.ToString()) },
                        { "failure-reason", Encoding.UTF8.GetBytes("Max retries exceeded") }
                    }
                }, stoppingToken);
            }

            consumer.Commit(result);
        }

        consumer.Close();
    }

    private void ProcessMessage(ConsumeResult<string, string> result)
    {
        var payload = JsonSerializer.Deserialize<JsonElement>(result.Message.Value);
        logger.LogInformation("Processed customer {Id}", payload.GetProperty("CustomerId").GetString());
    }
}
```

---

## 4. Kafka Transactions (Exactly-Once Semantics)

### The Problem

In a consume-transform-produce pipeline, you want the offset commit and the outgoing produce to be **atomic** — either both happen or neither does.

### Aspire Wiring (`TransformService/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.AddKafkaConsumerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "transform-service";
    settings.Config.GroupId = "transform-group";
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "transform-service";
    settings.Config.Acks = Acks.All;
    settings.Config.EnableIdempotence = true;
    settings.Config.TransactionalId = "transform-service-txn";
});

builder.Services.AddHostedService<TransactionalProcessor>();

var app = builder.Build();
app.Run();
```

### Consume-Transform-Produce with Transactions (`TransformService/TransactionalProcessor.cs`)

```csharp
public class TransactionalProcessor(
    IConsumer<string, string> consumer,
    IProducer<string, string> producer,
    ILogger<TransactionalProcessor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        producer.InitTransactions(TimeSpan.FromSeconds(30));
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            try
            {
                producer.BeginTransaction();

                // Transform and produce to a downstream topic
                var enriched = JsonSerializer.Serialize(new
                {
                    OriginalEvent = result.Message.Value,
                    EnrichedAt = DateTimeOffset.UtcNow,
                    Source = "transform-service"
                });

                producer.Produce("customer-upgraded-enriched-v1", new Message<string, string>
                {
                    Key = result.Message.Key,
                    Value = enriched
                });

                // Commit the consumer offset as part of the transaction
                producer.SendOffsetsToTransaction(
                    new[] { new TopicPartitionOffset(result.TopicPartition, result.Offset + 1) },
                    consumer.ConsumerGroupMetadata,
                    TimeSpan.FromSeconds(30));

                producer.CommitTransaction();
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Transaction failed, aborting");
                producer.AbortTransaction();
            }
        }

        consumer.Close();
    }
}
```

> **When to use transactions:** Only for consume-transform-produce pipelines where you need atomic offset + produce. For most use cases, at-least-once + idempotent consumers is simpler and sufficient.
