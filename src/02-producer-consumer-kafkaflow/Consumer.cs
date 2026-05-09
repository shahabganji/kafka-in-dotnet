#:package KafkaFlow.Microsoft.DependencyInjection@3.1.0
#:package KafkaFlow.Serializer.JsonCore@3.1.0
#:package KafkaFlow.LogHandler.Microsoft@3.1.0
#:package Microsoft.Extensions.Hosting@10.0.0

#:property JsonSerializerIsReflectionEnabledByDefault=true

using KafkaFlow;
using KafkaFlow.Serializer;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
                ?? throw new InvalidOperationException(
                    "ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .CreateTopicIfNotExists("hello-world", numberOfPartitions: 1, replicationFactor: 1)
        .AddConsumer(consumer => consumer
            .Topic("hello-world")
            .WithGroupId("hello-world-consumer")
            .WithBufferSize(100)
            .WithWorkersCount(1)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .AddMiddlewares(m => m
                .AddSingleTypeDeserializer<HelloMessage, JsonCoreDeserializer>()
                .AddTypedHandlers(h => h
                    .WithHandlerLifetime(InstanceLifetime.Singleton)
                    .AddHandler<HelloMessageHandler>())))));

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

public sealed class HelloMessageHandler(ILogger<HelloMessageHandler> log)
    : IMessageHandler<HelloMessage>
{
    public Task Handle(IMessageContext context, HelloMessage message)
    {
        log.LogInformation("<- {Topic}[{Partition}]@{Offset} key={Key} #{Counter} text={Text}",
            context.ConsumerContext.Topic,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset,
            context.Message.Key,
            message.Counter,
            message.Text);

        return Task.CompletedTask;
    }
}