namespace Producer.IntegrationTests;

/// <summary>
/// Connection details for the broker the fixture stood up: the host-side bootstrap
/// address (for the test's external consumer + the producer-under-test) and the
/// host-side Schema Registry URL.
/// </summary>
public sealed record BrokerConfig(string BootstrapServers, string SchemaRegistryUrl);

/// <summary>
/// A producer host started in-process via <see cref="WebApplicationFactory{TEntryPoint}"/>,
/// already publishing to <see cref="Topic"/>. <c>await using</c> disposal stops the host
/// and tears down the WAF.
/// </summary>
public sealed class RunningProducer(WebApplicationFactory<Program> factory, string topic)
    : IAsyncDisposable
{
    public string Topic { get; } = topic;

    public async ValueTask DisposeAsync() => await factory.DisposeAsync();
}

/// <summary>
/// Spins up a single Redpanda container that exposes both the Kafka API and a
/// Confluent-compatible Schema Registry on the host, and provides a one-call
/// <see cref="StartProducer(string)"/> helper that starts the producer-under-test
/// against this broker. Shared across every test in the class via
/// <see cref="IClassFixture{TFixture}"/>.
/// </summary>
public sealed class BrokerFixture : IAsyncLifetime
{
    private readonly RedpandaContainer _container = new RedpandaBuilder()
        .WithImage("docker.redpanda.com/redpandadata/redpanda:v25.1.1")
        .Build();

    /// <summary>Connection details for the broker — set after <see cref="InitializeAsync"/>.</summary>
    public BrokerConfig Config { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        await _container.StartAsync();
        Config = new BrokerConfig(
            BootstrapServers: _container.GetBootstrapAddress(),
            SchemaRegistryUrl: _container.GetSchemaRegistryAddress());
    }

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    /// <summary>
    /// Boots the producer-under-test (via <see cref="WebApplicationFactory{TEntryPoint}"/>)
    /// against this fixture's broker, publishing to <paramref name="topic"/> (or a
    /// freshly-generated unique topic if <c>null</c>). All configuration sources are
    /// cleared before the in-memory test config is applied, so the producer cannot
    /// fall back to <c>appsettings.json</c> or environment variables. The host is
    /// started before this method returns.
    /// </summary>
    public RunningProducer StartProducer(string? topic = null)
    {
        var topicName = topic ?? $"customer-upgraded-test-{Guid.NewGuid():N}";

        var overrides = new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"]     = Config.BootstrapServers,
            ["Kafka:SchemaRegistryUrl"]    = Config.SchemaRegistryUrl,
            ["Producer:Topic"]             = topicName,
            ["Producer:NumPartitions"]     = "1",
            ["Producer:ReplicationFactor"] = "1",
            ["Producer:IntervalMs"]        = "100",
        };

        var factory = new WebApplicationFactory<Program>().WithWebHostBuilder(host =>
        {
            host.ConfigureAppConfiguration((_, cfg) =>
            {
                cfg.Sources.Clear();
                cfg.AddInMemoryCollection(overrides);
            });
        });

        _ = factory.Services; // triggers host start → KafkaProducerWorker begins emitting

        return new RunningProducer(factory, topicName);
    }
}
