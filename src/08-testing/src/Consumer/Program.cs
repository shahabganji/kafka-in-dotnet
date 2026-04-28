using Consumer;
using KafkaFlow;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton<InMemoryCustomerUpgradedSink>();
builder.Services.AddSingleton<ICustomerUpgradedSink>(sp => sp.GetRequiredService<InMemoryCustomerUpgradedSink>());

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .WithSchemaRegistry(c => c.Url = registryUrl)
        .CreateTopicIfNotExists(CustomerUpgradedHandler.Topic, numberOfPartitions: 3, replicationFactor: 1)
        .AddConsumer(consumer => consumer
            .Topic(CustomerUpgradedHandler.Topic)
            .WithGroupId(CustomerUpgradedHandler.GroupId)
            .WithBufferSize(100)
            .WithWorkersCount(1)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .AddMiddlewares(m => m
                .AddSchemaRegistryAvroDeserializer()
                .AddTypedHandlers(h => h
                    .WithHandlerLifetime(InstanceLifetime.Singleton)
                    .AddHandler<CustomerUpgradedHandler>())))));

var app = builder.Build();

var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();

try { await app.RunAsync(); }
finally { await bus.StopAsync(); }
