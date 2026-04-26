using Confluent.SchemaRegistry.Serdes;
using KafkaFlow;
using KafkaFlow.Producers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Producer;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");
var maxMessages = int.TryParse(Environment.GetEnvironmentVariable("Producer__MaxMessages"), out var n) ? n : (int?)null;
var intervalMs = int.TryParse(Environment.GetEnvironmentVariable("Producer__IntervalMs"), out var ms) ? ms : 1000;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton<ICustomerUpgradedFactory, CustomerUpgradedFactory>();

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster => cluster
        .WithBrokers([bootstrap])
        .WithSchemaRegistry(c => c.Url = registryUrl)
        .CreateTopicIfNotExists(CustomerUpgradedProducerLoop.Topic, numberOfPartitions: 3, replicationFactor: 1)
        .AddProducer(CustomerUpgradedProducerLoop.ProducerName, producer => producer
            .DefaultTopic(CustomerUpgradedProducerLoop.Topic)
            .WithAcks(Acks.All)
            .AddMiddlewares(m => m.AddSchemaRegistryAvroSerializer(
                new AvroSerializerConfig { AutoRegisterSchemas = true })))));

builder.Services.AddHostedService(sp => new CustomerUpgradedProducerLoop(
    sp.GetRequiredService<IProducerAccessor>(),
    sp.GetRequiredService<ICustomerUpgradedFactory>(),
    sp.GetRequiredService<IHostApplicationLifetime>(),
    sp.GetRequiredService<ILogger<CustomerUpgradedProducerLoop>>())
{
    Interval = TimeSpan.FromMilliseconds(intervalMs),
    MaxMessages = maxMessages,
});

var app = builder.Build();

var bus = app.Services.CreateKafkaBus();
await bus.StartAsync();

try { await app.RunAsync(); }
finally { await bus.StopAsync(); }
