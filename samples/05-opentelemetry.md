# OpenTelemetry Integration

## Aspire Setup with OpenTelemetry (`AppHost/Program.cs`)

```csharp
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka")
    .WithKafkaUI();

builder.AddProject<Projects.ProducerApi>("producer-api")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.AddProject<Projects.ConsumerWorker>("consumer-worker")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
```

> Aspire automatically configures the OTel collector and dashboard — no extra infrastructure needed for local dev.

## Shared OTel Configuration (`Shared/Extensions/OpenTelemetryExtensions.cs`)

```csharp
public static class OpenTelemetryExtensions
{
    public static IHostApplicationBuilder AddKafkaObservability(this IHostApplicationBuilder builder)
    {
        builder.Services.AddOpenTelemetry()
            .WithTracing(tracing => tracing
                .AddSource("Kafka.Producer")
                .AddSource("Kafka.Consumer")
                .AddAspNetCoreInstrumentation()
            )
            .WithMetrics(metrics => metrics
                .AddMeter("Kafka.Producer")
                .AddMeter("Kafka.Consumer")
                .AddAspNetCoreInstrumentation()
            );

        return builder;
    }
}
```

## Trace Context Propagation — The Key Concept

Kafka doesn't propagate trace context automatically. You inject it into record headers on produce and extract it on consume, so a single trace spans the entire flow.

### Trace Context Helper (`Shared/Kafka/KafkaTraceContext.cs`)

```csharp
public static class KafkaTraceContext
{
    /// Inject the current trace context into Kafka headers
    public static Headers InjectTraceContext(Activity? activity)
    {
        var headers = new Headers();

        if (activity is null)
            return headers;

        headers.Add("traceparent", Encoding.UTF8.GetBytes(activity.Id!));

        if (activity.TraceStateString is not null)
            headers.Add("tracestate", Encoding.UTF8.GetBytes(activity.TraceStateString));

        return headers;
    }

    /// Extract the trace context from Kafka headers and create a linked activity
    public static ActivityContext? ExtractTraceContext(Headers? headers)
    {
        if (headers is null)
            return null;

        var traceparent = headers
            .FirstOrDefault(h => h.Key == "traceparent");

        if (traceparent is null)
            return null;

        var traceParentValue = Encoding.UTF8.GetString(traceparent.GetValueBytes());

        if (ActivityContext.TryParse(traceParentValue, null, out var context))
            return context;

        return null;
    }
}
```

## Traced Producer (`ProducerApi/Program.cs`)

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddKafkaProducerClient<string, string>("kafka", settings =>
{
    settings.Config.ClientId = "producer-api";
    settings.Config.Acks = Acks.All;
});

builder.AddKafkaObservability();

var app = builder.Build();

var producerSource = new ActivitySource("Kafka.Producer");

app.MapPost("/customers/{id}/upgrade", async (
    string id,
    IProducer<string, string> producer) =>
{
    using var activity = producerSource.StartActivity(
        "customer-upgraded-v1 publish",
        ActivityKind.Producer);

    activity?.SetTag("messaging.system", "kafka");
    activity?.SetTag("messaging.destination.name", "customer-upgraded-v1");
    activity?.SetTag("messaging.operation.type", "publish");
    activity?.SetTag("messaging.kafka.message.key", id);

    var @event = JsonSerializer.Serialize(new
    {
        CustomerId = id,
        UpgradedAt = DateTimeOffset.UtcNow,
        Tier = "Premium"
    });

    var result = await producer.ProduceAsync("customer-upgraded-v1", new Message<string, string>
    {
        Key = id,
        Value = @event,
        Headers = KafkaTraceContext.InjectTraceContext(activity)
    });

    activity?.SetTag("messaging.kafka.partition", result.Partition.Value);
    activity?.SetTag("messaging.kafka.offset", result.Offset.Value);

    return Results.Ok(new { result.Partition, result.Offset });
});

app.Run();
```

## Traced Consumer (`ConsumerWorker/CustomerEventsConsumer.cs`)

```csharp
public class CustomerEventsConsumer(
    IConsumer<string, string> consumer,
    ILogger<CustomerEventsConsumer> logger) : BackgroundService
{
    private static readonly ActivitySource ConsumerSource = new("Kafka.Consumer");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        consumer.Subscribe("customer-upgraded-v1");

        while (!stoppingToken.IsCancellationRequested)
        {
            var result = consumer.Consume(stoppingToken);

            // Extract trace context from the incoming message headers
            var parentContext = KafkaTraceContext.ExtractTraceContext(result.Message.Headers);

            using var activity = ConsumerSource.StartActivity(
                "customer-upgraded-v1 process",
                ActivityKind.Consumer,
                parentContext ?? default);

            activity?.SetTag("messaging.system", "kafka");
            activity?.SetTag("messaging.destination.name", "customer-upgraded-v1");
            activity?.SetTag("messaging.operation.type", "process");
            activity?.SetTag("messaging.kafka.consumer.group", "customer-events-group");
            activity?.SetTag("messaging.kafka.partition", result.Partition.Value);
            activity?.SetTag("messaging.kafka.offset", result.Offset.Value);
            activity?.SetTag("messaging.kafka.message.key", result.Message.Key);

            try
            {
                var payload = JsonSerializer.Deserialize<JsonElement>(result.Message.Value);
                logger.LogInformation("Customer {Id} upgraded to {Tier}",
                    payload.GetProperty("CustomerId").GetString(),
                    payload.GetProperty("Tier").GetString());

                activity?.SetStatus(ActivityStatusCode.Ok);
            }
            catch (Exception ex)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                activity?.RecordException(ex);
                throw;
            }

            consumer.Commit(result);
        }

        consumer.Close();
    }
}
```

## NuGet Packages

```xml
<PackageReference Include="OpenTelemetry.Extensions.Hosting" Version="1.11.0" />
<PackageReference Include="OpenTelemetry.Instrumentation.AspNetCore" Version="1.11.0" />
```

> Aspire's `ServiceDefaults` project typically includes OTel exporters (OTLP) out of the box. The packages above add the core tracing/metrics APIs.

## What you see in the Aspire Dashboard

```
HTTP POST /customers/42/upgrade
  └── customer-upgraded-v1 publish (Producer, 3ms)
        └── customer-upgraded-v1 process (Consumer, 12ms)
              messaging.system: kafka
              messaging.kafka.partition: 1
              messaging.kafka.offset: 47
              messaging.kafka.message.key: 42
```

A single trace flows from the HTTP request through Kafka to the consumer — no gaps, no guessing which message caused which effect.

## Key Takeaway

In event-driven systems, **observability is not optional**. Without trace propagation, every Kafka message is an island — you can't correlate a produce with its downstream consume. W3C Trace Context via headers makes this trivial.
