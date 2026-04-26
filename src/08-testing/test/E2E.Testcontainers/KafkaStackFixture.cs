using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using DotNet.Testcontainers.Networks;
using Testcontainers.Kafka;

namespace E2E.Testcontainers;

/// <summary>
/// Spins up Kafka + Confluent Schema Registry on a shared docker network.
/// Reused across every test in <see cref="KafkaStackCollection"/> so we only pay the container start-up once.
/// </summary>
public sealed class KafkaStackFixture : IAsyncLifetime
{
    private const string KafkaNetworkAlias = "kafka";
    private const int SchemaRegistryPort = 8081;

    private INetwork _network = null!;
    private KafkaContainer _kafka = null!;
    private IContainer _schemaRegistry = null!;

    public string BootstrapServers { get; private set; } = string.Empty;
    public string SchemaRegistryUrl { get; private set; } = string.Empty;

    public async ValueTask InitializeAsync()
    {
        _network = new NetworkBuilder().Build();
        await _network.CreateAsync();

        _kafka = new KafkaBuilder()
            .WithImage("confluentinc/cp-kafka:7.8.0")
            .WithNetwork(_network)
            .WithNetworkAliases(KafkaNetworkAlias)
            .WithListener($"{KafkaNetworkAlias}:19092")
            .Build();
        await _kafka.StartAsync();

        _schemaRegistry = new ContainerBuilder()
            .WithImage("confluentinc/cp-schema-registry:7.8.0")
            .WithNetwork(_network)
            .WithEnvironment("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .WithEnvironment("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", $"PLAINTEXT://{KafkaNetworkAlias}:19092")
            .WithEnvironment("SCHEMA_REGISTRY_LISTENERS", $"http://0.0.0.0:{SchemaRegistryPort}")
            .WithPortBinding(SchemaRegistryPort, assignRandomHostPort: true)
            .WithWaitStrategy(Wait.ForUnixContainer().UntilHttpRequestIsSucceeded(r => r.ForPath("/subjects").ForPort(SchemaRegistryPort)))
            .Build();
        await _schemaRegistry.StartAsync();

        BootstrapServers = _kafka.GetBootstrapAddress();
        SchemaRegistryUrl = $"http://{_schemaRegistry.Hostname}:{_schemaRegistry.GetMappedPublicPort(SchemaRegistryPort)}";
    }

    public async ValueTask DisposeAsync()
    {
        await _schemaRegistry.DisposeAsync();
        await _kafka.DisposeAsync();
        await _network.DisposeAsync();
    }
}

[CollectionDefinition(nameof(KafkaStackCollection))]
public sealed class KafkaStackCollection : ICollectionFixture<KafkaStackFixture>;
