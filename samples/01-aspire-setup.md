# Aspire Setup — Local Kafka Dev Environment

## AppHost Project (`AppHost/Program.cs`)

The Aspire AppHost orchestrates Kafka (Redpanda) and your .NET services for local development.

```csharp
var builder = DistributedApplication.CreateBuilder(args);

// Kafka broker (using Redpanda — lightweight, ZooKeeper-free)
var kafka = builder.AddKafka("kafka")
    .WithKafkaUI();

// Producer API
builder.AddProject<Projects.ProducerApi>("producer-api")
    .WithReference(kafka)
    .WaitFor(kafka);

// Consumer Worker
builder.AddProject<Projects.ConsumerWorker>("consumer-worker")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
```

## Producer API Setup (`ProducerApi/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

// Register a Kafka producer via Aspire — connection string injected automatically
builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "producer-api";
    settings.Config.Acks = Acks.All;
});

var app = builder.Build();

// Endpoints that use the producer will be shown in sample 02
app.Run();
```

## Consumer Worker Setup (`ConsumerWorker/Program.cs`)

```csharp
var builder = Host.CreateApplicationBuilder(args);

// Register a Kafka consumer via Aspire — connection string injected automatically
builder.AddKafkaConsumerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "consumer-worker";
    settings.Config.GroupId = "customer-events-group";
    settings.Config.AutoOffsetReset = AutoOffsetReset.Earliest;
    settings.Config.EnableAutoCommit = false;
});

// The background service that consumes messages will be shown in sample 02
builder.Services.AddHostedService<CustomerEventsConsumer>();

var app = builder.Build();
app.Run();
```

## NuGet Packages

```xml
<!-- AppHost project -->
<PackageReference Include="Aspire.Hosting.Kafka" Version="9.2.0" />

<!-- Producer / Consumer projects -->
<PackageReference Include="Aspire.Confluent.Kafka" Version="9.2.0" />
```

## What Aspire gives you

- **Kafka broker** running in a container (Redpanda by default)
- **Kafka UI** for topic inspection, consumer group monitoring
- **Connection string injection** — no hardcoded `localhost:9092`
- **Health checks** — services wait for Kafka readiness before starting
- **Aspire Dashboard** — see all services, logs, traces, and metrics in one place
