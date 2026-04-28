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

var topicInit = builder
    .AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
    .WithEntrypoint("/bin/bash")
    .WithArgs("-c",
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists --topic bu-transformation --partitions 1 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists --topic bu-fruits-transformation --partitions 1 --replication-factor 1")
    .WaitFor(broker);

builder.AddProject<KafkaStreamGettingStarted_Producer>("producer")
    .WithReference(broker)
    .WaitForCompletion(topicInit);

builder.AddProject<KafkaStreamGettingStarted_Streaming>("streaming")
    .WithReference(broker)
    .WaitForCompletion(topicInit);

builder.Build().Run();