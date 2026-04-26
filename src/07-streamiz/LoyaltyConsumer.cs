#:package KafkaFlow.Microsoft.DependencyInjection@4.2.0
#:package KafkaFlow.LogHandler.Microsoft@4.2.0
#:package KafkaFlow.Serializer.SchemaRegistry.ConfluentAvro@4.2.0
#:package Apache.Avro@1.12.1
#:package Microsoft.Extensions.Hosting@10.0.0

#:property JsonSerializerIsReflectionEnabledByDefault=true

using Contracts;
using KafkaFlow;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .WithSchemaRegistry(config => config.Url = registryUrl)
        .AddConsumer(consumer => consumer
            .Topic("customer-loyalty-upgraded")
            .WithGroupId("loyalty-consumer-kafkaflow")
            .WithBufferSize(100)
            .WithWorkersCount(1)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .AddMiddlewares(m => m
                .AddSchemaRegistryAvroDeserializer()
                .AddTypedHandlers(h => h
                    .WithHandlerLifetime(InstanceLifetime.Singleton)
                    .AddHandler<LoyaltyHandler>())))));

var app = builder.Build();

var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();

try { await app.RunAsync(); }
finally { await bus.StopAsync(); }


public sealed class LoyaltyHandler(ILogger<LoyaltyHandler> log)
    : IMessageHandler<CustomerLoyaltyUpgraded>
{
    public Task Handle(IMessageContext context, CustomerLoyaltyUpgraded message)
    {
        log.LogInformation(
            "<- {Topic}[{Partition}]@{Offset} customer={CustomerId} order={OrderId} total={Total} upgradedAt={UpgradedAt}",
            context.ConsumerContext.Topic,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset,
            message.CustomerId,
            message.OrderId,
            message.TotalAmount,
            DateTimeOffset.FromUnixTimeMilliseconds(message.UpgradedAt));

        return Task.CompletedTask;
    }
}

namespace Contracts
{
    // Inlined from generated/CustomerLoyaltyUpgraded.cs — keep in sync.
    // Must match {Namespace}.{Name} in the .avsc so KafkaFlow's SchemaRegistryTypeResolver can find it.
    public partial class CustomerLoyaltyUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerLoyaltyUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"TotalAmount\",\"type\":\"double\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public string OrderId { get; set; } = string.Empty;
        public double TotalAmount { get; set; }
        public long UpgradedAt { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => OrderId,
            2 => TotalAmount,
            3 => UpgradedAt,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: OrderId = (string)fieldValue; break;
                case 2: TotalAmount = (double)fieldValue; break;
                case 3: UpgradedAt = (long)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
