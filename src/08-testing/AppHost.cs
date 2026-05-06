#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2
#:package Aspire.Hosting.PostgreSQL@13.2.2

#pragma warning disable ASPIRECSHARPAPPS001

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("broker");

var schemaRegistry = builder
    .AddContainer("schema-registry", "confluentinc/cp-schema-registry", "7.8.0")
    .WithEnvironment("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
    .WithEnvironment("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "broker:9093")
    .WithEnvironment("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
    .WithHttpEndpoint(port: 8081, targetPort: 8081, name: "http")
    .WithHttpHealthCheck("/subjects", endpointName: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(kafka)
    .WithParentRelationship(kafka);

kafka.WithKafkaUI();

var postgres = builder.AddPostgres("postgres");
var customerDb = postgres.AddDatabase("customer-upgrades");

// Both apps are WebApplication-based (so WebApplicationFactory<Program> works in tests),
// but neither serves real HTTP — bind Kestrel to a random port so the two don't fight for :5000.
builder.AddProject("producer", "src/Producer/Producer.csproj")
    .WaitFor(kafka)
    .WaitFor(schemaRegistry)
    .WithEnvironment("ASPNETCORE_URLS", "http://127.0.0.1:0")
    .WithEnvironment("Kafka__BootstrapServers", kafka.Resource.ConnectionStringExpression)
    .WithEnvironment("Kafka__SchemaRegistryUrl", schemaRegistry.GetEndpoint("http"));

builder.AddProject("consumer", "src/Consumer/Consumer.csproj")
    .WaitFor(kafka)
    .WaitFor(schemaRegistry)
    .WaitFor(customerDb)
    .WithEnvironment("ASPNETCORE_URLS", "http://127.0.0.1:0")
    .WithEnvironment("Kafka__BootstrapServers", kafka.Resource.ConnectionStringExpression)
    .WithEnvironment("Kafka__SchemaRegistryUrl", schemaRegistry.GetEndpoint("http"))
    .WithEnvironment("Postgres__ConnectionString", customerDb.Resource.ConnectionStringExpression);

builder.Build().Run();
