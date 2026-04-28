#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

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

builder.AddProject("producer", "src/Producer/Producer.csproj")
    .WithReference(kafka).WaitFor(kafka)
    .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
    .WaitFor(schemaRegistry);

builder.AddProject("consumer", "src/Consumer/Consumer.csproj")
    .WithReference(kafka).WaitFor(kafka)
    .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
    .WaitFor(schemaRegistry);

builder.Build().Run();
