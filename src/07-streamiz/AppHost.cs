#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Aspire.Hosting.ApplicationModel;

#pragma warning disable ASPIRECSHARPAPPS001

const string SchemaContentType = "application/vnd.schemaregistry.v1+json";

static string AppHostDir([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;

var schemasDir = Path.Combine(AppHostDir(), "schemas");
var payloadsDir = Path.Combine(AppHostDir(), ".tmp-schema-payloads");
Directory.CreateDirectory(payloadsDir);

// File stem -> registry subject (TopicNameStrategy: <topic>-value). Drives both the wrap-step and the sidecar curls.
var schemaSubjects = new[]
{
    (File: "order",                     Subject: "orders-value"),
    (File: "order-item",                Subject: "order-items-value"),
    (File: "customer-loyalty-upgraded", Subject: "customer-loyalty-upgraded-value"),
};

// Pre-wrap each .avsc into the {"schema": "..."} envelope the registry expects, so the sidecar can curl-POST them as-is.
foreach (var (file, _) in schemaSubjects)
{
    var avsc = File.ReadAllText(Path.Combine(schemasDir, $"{file}.avsc"));
    var payload = JsonSerializer.Serialize(new { schema = avsc });
    File.WriteAllText(Path.Combine(payloadsDir, $"{file}.json"), payload);
}

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("broker");

var schemaRegistry = builder
    .AddContainer("schema-registry", "confluentinc/cp-schema-registry", "7.8.0")
    .WithEnvironment("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
    .WithEnvironment("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "broker:9093")
    .WithEnvironment("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
    .WithHttpEndpoint(port: 8081, targetPort: 8081, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(kafka);

var schemaRegistryEndpoint = schemaRegistry.GetEndpoint("http");

kafka.WithKafkaUI(kafkaUi =>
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

var topicInit = builder.AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
    .WithEntrypoint("/bin/bash")
    .WithArgs("-c",
        "until kafka-topics --bootstrap-server broker:9093 --list >/dev/null 2>&1; do echo 'waiting for kafka...'; sleep 1; done && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists --topic orders --partitions 1 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists --topic order-items --partitions 1 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists --topic customer-loyalty-upgraded --partitions 1 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --describe --topic orders && " +
        "kafka-topics --bootstrap-server broker:9093 --describe --topic order-items && " +
        "kafka-topics --bootstrap-server broker:9093 --describe --topic customer-loyalty-upgraded")
    .WaitFor(kafka)
    .WithParentRelationship(kafka);

var registerCurls = string.Join(
    " && ",
    schemaSubjects.Select(s =>
        $"curl -fsS -X POST -H 'Content-Type: {SchemaContentType}' --data @/payloads/{s.File}.json " +
        $"http://schema-registry:8081/subjects/{s.Subject}/versions && echo"));

var schemaInit = builder.AddContainer("schema-init", "curlimages/curl", "8.10.1")
    .WithBindMount(payloadsDir, "/payloads", isReadOnly: true)
    .WithEntrypoint("/bin/sh")
    .WithArgs("-c",
        "until curl -sf http://schema-registry:8081/subjects >/dev/null; do echo 'waiting for schema-registry...'; sleep 1; done && " +
        registerCurls)
    .WaitFor(schemaRegistry)
    .WithParentRelationship(schemaRegistry);

void AddApp(string name, string file) =>
    builder.AddCSharpApp(name, file)
        .WithReference(kafka).WaitFor(kafka)
        .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
        .WaitFor(schemaRegistry)
        .WaitForCompletion(topicInit)
        .WaitForCompletion(schemaInit);

AddApp("producer", "Producer.cs");
AddApp("loyalty-streamiz", "LoyaltyApp.cs");
AddApp("loyalty-consumer", "LoyaltyConsumer.cs");

builder.Build().Run();
