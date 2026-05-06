using Consumer;
using Consumer.Configs;
using KafkaFlow;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOptions<KafkaOptions>()
    .BindConfiguration("Kafka")
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<ConsumerOptions>()
    .BindConfiguration("Consumer")
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<PostgresOptions>()
    .BindConfiguration("Postgres")
    .ValidateDataAnnotations()
    .ValidateOnStart();

// KafkaFlow's AddKafka(...) configures the bus at registration time, before IOptions<T> is
// resolvable from DI. Read the same configuration sections directly for that one call.
// ValidateOnStart() above will reject invalid config at host startup, before any hosted service runs.
var kafkaOpts = builder.Configuration.GetSection("Kafka").Get<KafkaOptions>() ?? new KafkaOptions();
var consumerOpts = builder.Configuration.GetSection("Consumer").Get<ConsumerOptions>() ?? new ConsumerOptions();

// Pooled NpgsqlDataSource — built lazily so the connection string is read via IOptions at
// host-start time (after WAF / config-override callbacks have applied), not at DI registration.
builder.Services.AddSingleton<NpgsqlDataSource>(sp =>
{
    var pg = sp.GetRequiredService<IOptions<PostgresOptions>>().Value;
    return new NpgsqlDataSourceBuilder(pg.ConnectionString).Build();
});

builder.Services.AddSingleton<ICustomerUpgradedSink, PostgresCustomerUpgradedSink>();

builder.Services.AddKafka(kafka => kafka
    .UseMicrosoftLog()
    .AddCluster(cluster =>
    {
        cluster
            .WithBrokers([kafkaOpts.BootstrapServers])
            .WithSchemaRegistry(c => c.Url = kafkaOpts.SchemaRegistryUrl);

        if (consumerOpts.CreateTopicOnStart)
        {
            cluster.CreateTopicIfNotExists(
                consumerOpts.Topic, consumerOpts.NumPartitions, consumerOpts.ReplicationFactor);
        }

        cluster.AddConsumer(consumer => consumer
            .Topic(consumerOpts.Topic)
            .WithGroupId(consumerOpts.GroupId)
            .WithBufferSize(consumerOpts.BufferSize)
            .WithWorkersCount(consumerOpts.WorkersCount)
            .WithAutoOffsetReset(consumerOpts.AutoOffsetReset)
            .AddMiddlewares(m => m
                .AddSchemaRegistryAvroDeserializer()
                .AddTypedHandlers(h => h
                    .WithHandlerLifetime(InstanceLifetime.Singleton)
                    .AddHandler<CustomerUpgradedHandler>())));
    }));

// Registration order = startup order. DatabaseInitializer must run before KafkaConsumerWorker
// so the table exists before any message arrives at the sink.
builder.Services.AddHostedService<DatabaseInitializer>();
builder.Services.AddHostedService<KafkaConsumerWorker>();

var app = builder.Build();

app.MapGet("/health", () => Results.Ok("ok"));

await app.RunAsync();

// Exposed for WebApplicationFactory<Program> in the integration-test project.
public partial class Program;
