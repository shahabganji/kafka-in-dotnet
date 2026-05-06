namespace Consumer.IntegrationTests;

/// <summary>Connection details for the Kafka broker + Schema Registry the fixture stood up.</summary>
public sealed record BrokerConfig(string BootstrapServers, string SchemaRegistryUrl);

/// <summary>Connection details for the Postgres database the fixture stood up.</summary>
public sealed record DatabaseConfig(string ConnectionString);

/// <summary>
/// A consumer host started in-process via <see cref="WebApplicationFactory{TEntryPoint}"/>,
/// already subscribed to <see cref="Topic"/> and writing to the fixture's database via
/// the configured group id. <c>await using</c> disposal stops the host, tears down WAF,
/// and restores any environment variables the fixture set on the test process.
/// </summary>
public sealed class RunningConsumer(
    WebApplicationFactory<Program> factory,
    string topic,
    string groupId,
    IAsyncDisposable envScope) : IAsyncDisposable
{
    public string Topic { get; } = topic;
    public string GroupId { get; } = groupId;

    public async ValueTask DisposeAsync()
    {
        await factory.DisposeAsync();
        await envScope.DisposeAsync();
    }
}

/// <summary>
/// Sets a batch of process-wide environment variables on construction and restores their
/// previous values on disposal. Used by <see cref="StackFixture.StartConsumer(string)"/> to
/// override config that the consumer Program.cs reads synchronously, before WAF's
/// <c>ConfigureAppConfiguration</c> callback would otherwise apply.
/// </summary>
internal sealed class EnvVarScope : IAsyncDisposable
{
    private readonly Dictionary<string, string?> _previous;

    public EnvVarScope(IDictionary<string, string?> values)
    {
        _previous = new Dictionary<string, string?>(values.Count);
        foreach (var (key, value) in values)
        {
            _previous[key] = Environment.GetEnvironmentVariable(key);
            Environment.SetEnvironmentVariable(key, value);
        }
    }

    public ValueTask DisposeAsync()
    {
        foreach (var (key, prev) in _previous)
        {
            Environment.SetEnvironmentVariable(key, prev);
        }
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Spins up the full integration stack — a single Redpanda container exposing the Kafka API
/// and a Confluent-compatible Schema Registry, plus a Postgres container. Provides a
/// one-call <see cref="StartConsumer(string)"/> helper that boots the consumer-under-test
/// against this stack. Shared across every test in the class via <see cref="IClassFixture{TFixture}"/>.
/// </summary>
public sealed class StackFixture : IAsyncLifetime
{
    private readonly RedpandaContainer _redpanda = new RedpandaBuilder()
        .WithImage("docker.redpanda.com/redpandadata/redpanda:v25.1.1")
        .Build();

    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder()
        .WithImage("postgres:17.2-alpine")
        .Build();

    /// <summary>Broker connection details — set after <see cref="InitializeAsync"/>.</summary>
    public BrokerConfig Broker { get; private set; } = null!;

    /// <summary>Database connection details — set after <see cref="InitializeAsync"/>.</summary>
    public DatabaseConfig Database { get; private set; } = null!;

    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(_redpanda.StartAsync(), _postgres.StartAsync());
        Broker = new BrokerConfig(_redpanda.GetBootstrapAddress(), _redpanda.GetSchemaRegistryAddress());
        Database = new DatabaseConfig(_postgres.GetConnectionString());
    }

    public async ValueTask DisposeAsync()
    {
        await _redpanda.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    /// <summary>
    /// Boots the consumer-under-test (via <see cref="WebApplicationFactory{TEntryPoint}"/>)
    /// against this fixture's broker and database, subscribed to <paramref name="topic"/>
    /// (or a freshly-generated unique topic if <c>null</c>) under a unique consumer group
    /// so committed offsets from previous runs cannot bleed in. All configuration sources
    /// are cleared before the in-memory test config is applied. The host is started before
    /// this method returns; the schema (the <c>customer_upgrades</c> table) is created by
    /// <c>DatabaseInitializer</c> as part of host startup.
    /// </summary>
    public RunningConsumer StartConsumer(string? topic = null)
    {
        var topicName = topic ?? $"customer-upgraded-test-{Guid.NewGuid():N}";
        var groupId   = $"integration-test-{Guid.NewGuid():N}";

        // Pre-create the topic before booting the consumer host — doubles as a broker-readiness
        // probe and means KafkaFlow's CreateTopicOnStart is set to false below (already covered).
        EnsureTopicExists(topicName);

        // Why env vars instead of WebApplicationFactory.ConfigureAppConfiguration:
        //   Consumer/Program.cs reads Configuration synchronously to feed KafkaFlow's AddKafka()
        //   at registration time. WAF's ConfigureAppConfiguration callback runs *during*
        //   builder.Build(), which is *after* those reads. Env vars, in contrast, are picked up
        //   by WebApplication.CreateBuilder(args) before any user code runs, so they're visible
        //   to the up-front Get<T>() calls. The dispose at the end of the test cleans them up.
        var envScope = new EnvVarScope(new Dictionary<string, string?>
        {
            ["Kafka__BootstrapServers"]      = Broker.BootstrapServers,
            ["Kafka__SchemaRegistryUrl"]     = Broker.SchemaRegistryUrl,
            ["Postgres__ConnectionString"]   = Database.ConnectionString,
            ["Consumer__Topic"]              = topicName,
            ["Consumer__GroupId"]            = groupId,
            ["Consumer__NumPartitions"]      = "1",
            ["Consumer__ReplicationFactor"]  = "1",
            ["Consumer__AutoOffsetReset"]    = "Earliest",
            ["Consumer__CreateTopicOnStart"] = "false",   // we pre-created via EnsureTopicExists
        });

        var factory = new WebApplicationFactory<Program>();

        _ = factory.Services; // triggers host start → DatabaseInitializer + KafkaConsumerWorker

        return new RunningConsumer(factory, topicName, groupId, envScope);
    }

    private void EnsureTopicExists(string topicName)
    {
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = Broker.BootstrapServers }).Build();

        try
        {
            admin.CreateTopicsAsync([
                new TopicSpecification { Name = topicName, NumPartitions = 1, ReplicationFactor = 1 }
            ]).GetAwaiter().GetResult();
        }
        catch (CreateTopicsException ex) when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // already there — fine
        }
    }
}
