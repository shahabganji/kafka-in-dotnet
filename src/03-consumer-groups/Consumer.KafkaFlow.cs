#:package KafkaFlow.Microsoft.DependencyInjection@3.1.0
#:package KafkaFlow.Serializer.JsonCore@3.1.0
#:package KafkaFlow.LogHandler.Microsoft@3.1.0
#:package Microsoft.Extensions.Hosting@10.0.0

#:property JsonSerializerIsReflectionEnabledByDefault=true

using KafkaFlow;
using KafkaFlow.Serializer;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

if (Environment.GetEnvironmentVariable("WARMUP") == "1") { Console.WriteLine("warmup complete."); return; }

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var instance = $"kafkaflow-{Environment.ProcessId}";

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .AddConsumer(consumer => consumer
            .Topic("orders")
            .WithGroupId("orders-kafkaflow")
            .WithName(instance)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .WithBufferSize(100)
            .WithWorkersCount(1)
            .AddMiddlewares(m => m
                .AddSingleTypeDeserializer<Order, JsonCoreDeserializer>()
                .AddTypedHandlers(h => h
                    .WithHandlerLifetime(InstanceLifetime.Singleton)
                    .AddHandler<OrderHandler>())))));

var app = builder.Build();

var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();

try { await app.RunAsync(); }
finally { await bus.StopAsync(); }


public sealed record Order(int Number, string Customer, decimal Amount);

public sealed class OrderHandler(ILogger<OrderHandler> log) : IMessageHandler<Order>
{
    public Task Handle(IMessageContext context, Order message)
    {
        log.LogInformation("[kafkaflow-{Pid}] <- p{Partition}@{Offset} key={Key} #{Number} customer={Customer} amount={Amount}",
            Environment.ProcessId,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset,
            context.Message.Key,
            message.Number,
            message.Customer,
            message.Amount);
        return Task.CompletedTask;
    }
}
