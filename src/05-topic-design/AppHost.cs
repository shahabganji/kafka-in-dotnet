#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Aspire.Hosting.ApplicationModel;

#pragma warning disable ASPIRECSHARPAPPS001

static string AppHostDir([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;

const string SchemaContentType = "application/vnd.schemaregistry.v1+json";

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder
    .AddKafka("broker");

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

// --- demo-flow custom commands -----------------------------------------------
// The narrative here is "look at what subjects exist after each producer runs".
// 01 · list  → see how many subjects, with what shape
// 99 · reset → wipe subjects between strategies so the next demo starts clean

var http = new HttpClient();

async Task<ExecuteCommandResult> ListSubjectsAsync(ExecuteCommandContext ctx)
{
    var resp = await http.GetAsync($"{schemaRegistryEndpoint.Url}/subjects", ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {body}");
}

async Task<ExecuteCommandResult> DeleteAllSubjectsAsync(ExecuteCommandContext ctx)
{
    var listResp = await http.GetAsync($"{schemaRegistryEndpoint.Url}/subjects", ctx.CancellationToken);
    if (!listResp.IsSuccessStatusCode)
    {
        var body = await listResp.Content.ReadAsStringAsync(ctx.CancellationToken);
        return CommandResults.Failure($"list HTTP {(int)listResp.StatusCode}: {body}");
    }

    var subjects = JsonSerializer.Deserialize<string[]>(
        await listResp.Content.ReadAsStringAsync(ctx.CancellationToken)) ?? [];

    foreach (var subject in subjects)
    {
        // soft delete first, then permanent — Schema Registry refuses permanent without prior soft.
        var soft = await http.DeleteAsync(
            $"{schemaRegistryEndpoint.Url}/subjects/{Uri.EscapeDataString(subject)}",
            ctx.CancellationToken);
        if (!soft.IsSuccessStatusCode)
        {
            var b = await soft.Content.ReadAsStringAsync(ctx.CancellationToken);
            return CommandResults.Failure($"soft delete {subject}: HTTP {(int)soft.StatusCode}: {b}");
        }
        var hard = await http.DeleteAsync(
            $"{schemaRegistryEndpoint.Url}/subjects/{Uri.EscapeDataString(subject)}?permanent=true",
            ctx.CancellationToken);
        if (!hard.IsSuccessStatusCode)
        {
            var b = await hard.Content.ReadAsStringAsync(ctx.CancellationToken);
            return CommandResults.Failure($"hard delete {subject}: HTTP {(int)hard.StatusCode}: {b}");
        }
    }
    return CommandResults.Success();
}

CommandOptions Opts(string description, string icon) => new()
{
    Description = description,
    IconName = icon,
    IconVariant = IconVariant.Regular
};

schemaRegistry
    .WithCommand("01-list-subjects", "01 · List subjects",
        ListSubjectsAsync,
        Opts("GET /subjects — what subjects has Schema Registry seen so far? Empty after a reset; populated once a producer has produced.", "List"))
    .WithCommand("99-reset", "99 · Delete all subjects (cleanup)",
        DeleteAllSubjectsAsync,
        Opts("Soft-delete + permanent-delete every subject. Run between strategies so each demo starts from a clean registry.", "Delete"));

// --- producer / consumer apps -------------------------------------------------
// Three pairs, one per subject-name strategy. Each pair uses a distinct topic
// suffix so subjects don't collide if the user starts more than one at a time.

var fileDir = AppHostDir();

void AddPair(string suffix, string producerFile, string consumerFile)
{
    var pair = builder.AddCSharpApp($"producer-{suffix}", Path.Combine(fileDir, producerFile))
        .WithReference(kafka).WaitFor(kafka)
        .WithEnvironment("SchemaRegistry__Url", schemaRegistryEndpoint)
        .WaitFor(schemaRegistry)
        .WithExplicitStart();

    builder.AddCSharpApp($"consumer-{suffix}", Path.Combine(fileDir, consumerFile))
        .WithReference(kafka).WaitFor(kafka)
        .WithEnvironment("SchemaRegistry__Url", schemaRegistryEndpoint)
        .WaitFor(schemaRegistry)
        .WithExplicitStart()
        .WithParentRelationship(pair)
        ;
}

AddPair("topic-name",        "TopicNameProducer.cs",        "TopicNameConsumer.cs");
AddPair("record-name",       "RecordNameProducer.cs",       "RecordNameConsumer.cs");
AddPair("topic-record-name", "TopicRecordNameProducer.cs",  "TopicRecordNameConsumer.cs");

builder.Build().Run();
