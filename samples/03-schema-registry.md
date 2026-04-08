# Schema Registry & Serialization

## Aspire Setup with Schema Registry (`AppHost/Program.cs`)

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithSchemaRegistry()
    .WithKafkaUI();

builder.AddProject<Projects.ProducerApi>("producer-api")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.AddProject<Projects.ConsumerWorker>("consumer-worker")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
```

## Defining an Avro Schema (`CustomerUpgraded.avsc`)

```json
{
  "type": "record",
  "name": "CustomerUpgraded",
  "namespace": "Kafka.NET.Events",
  "fields": [
    { "name": "CustomerId", "type": "string" },
    { "name": "UpgradedAt", "type": { "type": "long", "logicalType": "timestamp-millis" } },
    { "name": "Tier", "type": "string" }
  ]
}
```

> Generate a C# class from this schema using `avrogen`:
> ```bash
> dotnet tool install --global Apache.Avro.Tools
> avrogen -s CustomerUpgraded.avsc .
> ```

## Producer with Schema Registry (`ProducerApi/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddKafkaProducerClient<string, CustomerUpgraded>("kafka", settings =>
{
    settings.Config.ClientId = "producer-api";
    settings.Config.Acks = Acks.All;
});

// Register the Avro serializer that talks to Schema Registry
builder.Services.AddSingleton<IAsyncSerializer<CustomerUpgraded>>(sp =>
{
    var schemaRegistryClient = sp.GetRequiredService<ISchemaRegistryClient>();
    return new AvroSerializer<CustomerUpgraded>(schemaRegistryClient, new AvroSerializerConfig
    {
        AutoRegisterSchemas = true,
        SubjectNameStrategy = SubjectNameStrategy.TopicRecord
    });
});

var app = builder.Build();

app.MapPost("/customers/{id}/upgrade", async (
    string id,
    IProducer<string, CustomerUpgraded> producer) =>
{
    var @event = new CustomerUpgraded
    {
        CustomerId = id,
        UpgradedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        Tier = "Premium"
    };

    var result = await producer.ProduceAsync("customer-upgraded-v1", new Message<string, CustomerUpgraded>
    {
        Key = id,
        Value = @event
    });

    return Results.Ok(new { result.Partition, result.Offset });
});

app.Run();
```

## Consumer with Schema Registry (`ConsumerWorker/CustomerEventsConsumer.cs`)

```csharp
public class CustomerEventsConsumer(
    IConsumer<string, CustomerUpgraded> consumer,
    ILogger<CustomerEventsConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            logger.LogInformation(
                "Customer {Id} upgraded to {Tier}",
                result.Message.Value.CustomerId,
                result.Message.Value.Tier);

            consumer.Commit(result);
        }

        consumer.Close();
    }
}
```

## Consumer Aspire Wiring (`ConsumerWorker/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.AddKafkaConsumerClient<string, CustomerUpgraded>("kafka", settings =>
{
    settings.Config.ClientId = "consumer-worker";
    settings.Config.GroupId = "customer-events-group";
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

// Register the Avro deserializer
builder.Services.AddSingleton<IDeserializer<CustomerUpgraded>>(sp =>
{
    var schemaRegistryClient = sp.GetRequiredService<ISchemaRegistryClient>();
    return new AvroDeserializer<CustomerUpgraded>(schemaRegistryClient);
});

builder.Services.AddHostedService<CustomerEventsConsumer>();

var app = builder.Build();
app.Run();
```

## NuGet Packages

```xml
<PackageReference Include="Confluent.SchemaRegistry" Version="2.8.0" />
<PackageReference Include="Confluent.SchemaRegistry.Serdes.Avro" Version="2.8.0" />
<!-- Or for Protobuf: -->
<PackageReference Include="Confluent.SchemaRegistry.Serdes.Protobuf" Version="2.8.0" />
```

## Why Schema Registry Matters

- **Contract enforcement:** producer and consumer agree on the shape of data
- **Schema evolution:** add fields without breaking existing consumers (backward compatibility)
- **Catch breaking changes** at produce-time, not in production at 2 AM
- **Smaller payloads:** Avro/Protobuf are binary, much smaller than JSON

## Schema Compatibility Modes

| Mode | Rule | Use When |
|------|------|----------|
| **Backward** (default) | New schema can read old data | Consumers upgrade first |
| **Forward** | Old schema can read new data | Producers upgrade first |
| **Full** | Both directions | Safest, most restrictive |
| **None** | No checks | Development/prototyping only |
