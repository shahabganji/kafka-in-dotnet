using Projects;

var builder = DistributedApplication.CreateBuilder(args);

builder.AddAzureCosmosDB("db").RunAsEmulator();


var broker = builder
    .AddKafka("broker");

var schemaRegistry = builder
    .AddContainer("schema-registry", "confluentinc/cp-schema-registry", "7.8.0")
    .WithEnvironment("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
    .WithEnvironment("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "broker:9093")
    .WithEnvironment("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
    .WithHttpEndpoint(port: 8081, targetPort: 8081, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(broker);

var schemaRegistryEndpoint = schemaRegistry.GetEndpoint("http");

broker.WithKafkaUI(kafkaUi =>
{
    kafkaUi
        .WithEnvironment(ctx =>
        {
            ctx.EnvironmentVariables["KAFKA_CLUSTERS_0_SCHEMAREGISTRY"] =
                ReferenceExpression.Create(
                    $"http://schema-registry:{schemaRegistryEndpoint.Property(EndpointProperty.TargetPort)}");
        })
        .WaitFor(schemaRegistry);
});

var producer = builder.AddProject<KafkaStreamGettingStarted_Producer>("producer")
    .WithReference(broker)
    .WaitForStart(broker);

builder.AddProject<KafkaStreamGettingStarted_Streaming>("streaming")
    .WithReference(broker)
    .WaitForStart(broker)
    .WaitFor(producer);

builder.Build().Run();