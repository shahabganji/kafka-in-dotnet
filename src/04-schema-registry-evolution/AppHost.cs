#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Aspire.Hosting.ApplicationModel;

#pragma warning disable ASPIRECSHARPAPPS001

const string Subject = "customer-upgraded-value";
const string SchemaContentType = "application/vnd.schemaregistry.v1+json";

static string AppHostDir([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;
var schemasDir = Path.Combine(AppHostDir(), "schemas");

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
// Numbered prefix keeps them in walking order in the Aspire dashboard.
// Each one is the dashboard equivalent of a script under scripts/.

var http = new HttpClient();

async Task<ExecuteCommandResult> RegisterSchemaAsync(string version, ExecuteCommandContext ctx)
{
    var file = Path.Combine(schemasDir, $"customer-upgraded-{version}.avsc");
    if (!File.Exists(file))
        return CommandResults.Failure($"schema file not found: {file}");

    var schemaJson = await File.ReadAllTextAsync(file, ctx.CancellationToken);
    var payload = JsonSerializer.Serialize(new { schema = schemaJson });
    using var req = new HttpRequestMessage(
        HttpMethod.Post,
        $"{schemaRegistryEndpoint.Url}/subjects/{Subject}/versions")
    {
        Content = new StringContent(payload, Encoding.UTF8, SchemaContentType)
    };

    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {body}");
}

async Task<ExecuteCommandResult> SetCompatibilityAsync(string mode, ExecuteCommandContext ctx)
{
    var payload = JsonSerializer.Serialize(new { compatibility = mode });
    using var req = new HttpRequestMessage(
        HttpMethod.Put,
        $"{schemaRegistryEndpoint.Url}/config/{Subject}")
    {
        Content = new StringContent(payload, Encoding.UTF8, SchemaContentType)
    };

    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {body}");
}

async Task<ExecuteCommandResult> CheckCompatibilityAsync(string version, ExecuteCommandContext ctx)
{
    var file = Path.Combine(schemasDir, $"customer-upgraded-{version}.avsc");
    if (!File.Exists(file))
        return CommandResults.Failure($"schema file not found: {file}");

    var schemaJson = await File.ReadAllTextAsync(file, ctx.CancellationToken);
    var payload = JsonSerializer.Serialize(new { schema = schemaJson });
    using var req = new HttpRequestMessage(
        HttpMethod.Post,
        $"{schemaRegistryEndpoint.Url}/compatibility/subjects/{Subject}/versions/latest")
    {
        Content = new StringContent(payload, Encoding.UTF8, SchemaContentType)
    };

    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    if (!resp.IsSuccessStatusCode)
        return CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {body}");

    using var doc = JsonDocument.Parse(body);
    var compatible = doc.RootElement.TryGetProperty("is_compatible", out var prop) && prop.GetBoolean();
    return compatible
        ? CommandResults.Success()
        : CommandResults.Failure($"INCOMPATIBLE: {body}");
}

async Task<ExecuteCommandResult> ListSubjectsAsync(ExecuteCommandContext ctx)
{
    var resp = await http.GetAsync($"{schemaRegistryEndpoint.Url}/subjects", ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {body}");
}

CommandOptions Opts(string description, string icon) => new()
{
    Description = description,
    IconName = icon,
    IconVariant = IconVariant.Regular
};

schemaRegistry
    .WithCommand("01-register-v1", "01 · Register schema v1 (baseline)",
        ctx => RegisterSchemaAsync("v1", ctx),
        Opts("POST schemas/customer-upgraded-v1.avsc → /subjects/customer-upgraded-value/versions. Baseline schema, no compatibility check.", "DatabaseArrowUp"))
    .WithCommand("02-check-compat-v2", "02 · Check v2 compatibility (BACKWARD)",
        ctx => CheckCompatibilityAsync("v2", ctx),
        Opts("POST v2 to /compatibility/subjects/.../versions/latest under current mode (BACKWARD). Fails the command if is_compatible=false.", "Checkmark"))
    .WithCommand("02b-check-compat-v2-bad", "02b · Check v2-bad compatibility (BACKWARD) — should FAIL",
        ctx => CheckCompatibilityAsync("v2-bad", ctx),
        Opts("Posts v2-bad (Region is required with no default) under BACKWARD. Expected: is_compatible=false — this is what BACKWARD forbids: adding a required field.", "DismissCircle"))
    .WithCommand("03-register-v2", "03 · Register schema v2",
        ctx => RegisterSchemaAsync("v2", ctx),
        Opts("Adds Region as nullable union with default null — BACKWARD-compatible with v1. Run 02 first.", "DatabaseArrowUp"))
    .WithCommand("03b-try-register-v2-bad", "03b · Try to register v2-bad — should FAIL",
        ctx => RegisterSchemaAsync("v2-bad", ctx),
        Opts("Tries to POST v2-bad to /subjects/.../versions. Registry enforces compat → expect HTTP 409 Conflict.", "DismissCircle"))
    .WithCommand("04-set-compat-forward", "04 · Set compatibility = FORWARD",
        ctx => SetCompatibilityAsync("FORWARD", ctx),
        Opts("PUT compatibility=FORWARD on subject. Switches the rule before the producer-first hop.", "ArrowSync"))
    .WithCommand("05-check-compat-v3", "05 · Check v3 compatibility (FORWARD)",
        ctx => CheckCompatibilityAsync("v3", ctx),
        Opts("Verifies v3 is FORWARD-compatible with v2 (latest). Fails the command if not.", "Checkmark"))
    .WithCommand("06-register-v3", "06 · Register schema v3",
        ctx => RegisterSchemaAsync("v3", ctx),
        Opts("Adds LoyaltyPoints with default 0 — FORWARD-compatible with v2. Run 05 first.", "DatabaseArrowUp"))
    .WithCommand("07-reset-compat-backward", "07 · Reset compatibility = BACKWARD",
        ctx => SetCompatibilityAsync("BACKWARD", ctx),
        Opts("Restores subject to BACKWARD for the next clean run.", "ArrowReset"))
    .WithCommand("99-list-subjects", "99 · List subjects",
        ListSubjectsAsync,
        Opts("GET /subjects — quick sanity check. Empty array = clean registry.", "List"));

void AddApp(string name, string file) =>
    builder.AddCSharpApp(name, file)
        .WithReference(kafka).WaitFor(kafka)
        .WithEnvironment("SchemaRegistry__Url", schemaRegistry.GetEndpoint("http"))
        .WaitFor(schemaRegistry)
        .WithExplicitStart();

AddApp("producer-v1", "ProducerV1.cs");
AddApp("producer-v2", "ProducerV2.cs");
AddApp("producer-v2-bad", "ProducerV2Bad.cs");
AddApp("producer-v3", "ProducerV3.cs");
AddApp("consumer-v1", "ConsumerV1.cs");
AddApp("consumer-v2", "ConsumerV2.cs");
AddApp("consumer-v3", "ConsumerV3.cs");

builder.Build().Run();
