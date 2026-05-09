#:package KafkaFlow.Microsoft.DependencyInjection@3.1.0
#:package KafkaFlow.Serializer.JsonCore@3.1.0
#:package KafkaFlow.LogHandler.Microsoft@3.1.0
#:package Microsoft.Extensions.Hosting@10.0.0
#:property JsonSerializerIsReflectionEnabledByDefault=true

using Confluent.Kafka;
using KafkaFlow;
using KafkaFlow.Producers;
using KafkaFlow.Serializer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Acks = KafkaFlow.Acks;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
                ?? throw new InvalidOperationException(
                    "ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .CreateTopicIfNotExists("hello-world", numberOfPartitions: 1, replicationFactor: 1)
        .AddProducer("hello-world-producer", producer => producer
            .DefaultTopic("hello-world")
            .WithAcks(Acks.All)
            .WithLingerMs(5)
            .WithProducerConfig(new ProducerConfig
            {
                BatchSize = 1_048_576, // 1 MiB
                BatchNumMessages = 10_000,
                CompressionType = CompressionType.Lz4,
                EnableIdempotence = true, // requires Acks.All
            })
            .AddMiddlewares(m => m.AddSerializer<JsonCoreSerializer>()))));

builder.Services.AddHostedService<ProducerLoop>();

var app = builder.Build();

var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();

try
{
    await app.RunAsync();
}
finally
{
    await bus.StopAsync();
}

public sealed record HelloMessage(int Counter, string Text, DateTimeOffset At);

public sealed class ProducerLoop(
    IProducerAccessor producers,
    ILogger<ProducerLoop> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var producer = producers["hello-world-producer"];
        var counter = 0;

        log.LogInformation("producer started — topic=hello-world");

        while (!stoppingToken.IsCancellationRequested)
        {
            var key = $"greeting-{counter}";
            var msg = new HelloMessage(counter, $"Hello, KafkaFlow #{counter}", DateTimeOffset.UtcNow);

            var result = await producer.ProduceAsync(key, msg);

            log.LogInformation("-> {Topic}[{Partition}]@{Offset} key={Key}",
                result.Topic, result.Partition.Value, result.Offset.Value, key);

            counter++;

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        log.LogInformation("producer stopped.");
    }
}