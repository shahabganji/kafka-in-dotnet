using Aspire.Hosting.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace E2E.Aspire;

/// <summary>
/// Spins up the same resource graph as <c>AppHost.cs</c> via <see cref="DistributedApplicationTestingBuilder"/>:
/// Aspire's <c>AddKafka</c> broker, a Confluent Schema Registry sidecar, and the actual
/// <c>src/Producer</c> + <c>src/Consumer</c> projects. Tests assert observable behaviour of those real
/// binaries through the Kafka admin API.
/// </summary>
public sealed class AspireStackFixture : IAsyncLifetime
{
    private DistributedApplication _app = null!;

    public string BootstrapServers { get; private set; } = string.Empty;
    public string SchemaRegistryUrl { get; private set; } = string.Empty;
    public ResourceNotificationService ResourceNotifications => _app.ResourceNotifications;

    public async ValueTask InitializeAsync()
    {
        var builder = DistributedApplicationTestingBuilder.Create(args: []);
        builder.Services.AddLogging();

        var kafka = builder.AddKafka("broker", port: 9094)
            .WithEndpointProxySupport(false);

        var schemaRegistry = builder
            .AddContainer("schema-registry", "confluentinc/cp-schema-registry", "7.8.0")
            .WithEnvironment("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .WithEnvironment("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "broker:9093")
            .WithEnvironment("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .WithHttpEndpoint(targetPort: 8081, name: "http")
            .WithHttpHealthCheck("/subjects", endpointName: "http")
            .WaitFor(kafka);

        builder.AddProject<Projects.Producer>("producer")
            .WithReference(kafka).WaitFor(kafka)
            .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
            .WithEnvironment("Producer__MaxMessages", "100")
            .WithEnvironment("Producer__IntervalMs", "0")
            .WaitFor(schemaRegistry);

        builder.AddProject<Projects.Consumer>("consumer")
            .WithReference(kafka).WaitFor(kafka)
            .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
            .WaitFor(schemaRegistry);

        _app = await builder.BuildAsync();

        using var startCts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await _app.StartAsync(startCts.Token);

        using var readyCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await _app.ResourceNotifications.WaitForResourceHealthyAsync(kafka.Resource.Name, readyCts.Token);
        await _app.ResourceNotifications.WaitForResourceHealthyAsync(schemaRegistry.Resource.Name, readyCts.Token);
        await _app.ResourceNotifications.WaitForResourceAsync("consumer", KnownResourceStates.Running, readyCts.Token);

        BootstrapServers = await _app.GetConnectionStringAsync(kafka.Resource.Name)
            ?? throw new InvalidOperationException("kafka connection string is not available");
        SchemaRegistryUrl = _app.GetEndpoint(schemaRegistry.Resource.Name, "http").ToString().TrimEnd('/');
    }

    public async ValueTask DisposeAsync()
    {
        if (_app is not null)
        {
            await _app.StopAsync();
            await _app.DisposeAsync();
        }
    }
}

[CollectionDefinition(nameof(AspireStackCollection))]
public sealed class AspireStackCollection : ICollectionFixture<AspireStackFixture>;
