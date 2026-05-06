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

// Apicurio Registry is the only schema registry in this demo.
// It serves two APIs on the same port:
//   - native Apicurio API at /apis/registry/v2  (used by A1–A7 to expose globalId/contentId)
//   - Confluent-compatible API at /apis/ccompat/v7  (used by producers/consumers, Kafka UI, and 01–99)
// In-memory variant (ephemeral, no persistence).
var apicurio = builder
    .AddContainer("apicurio", "quay.io/apicurio/apicurio-registry", "3.2.1")
    // Confluent SDK's LookupSchema posts the embedded schema and expects canonical
    // (parsed-form) comparison. Default ccompat mode hashes raw bytes, so producers
    // with AutoRegisterSchemas=false fail with 40403 even after registering the same
    // schema from a differently-formatted .avsc file.
    .WithEnvironment("APICURIO_CCOMPAT_USE_CANONICAL_HASH", "true")
    .WithHttpEndpoint(port: 8080, targetPort: 8080, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(kafka);

var apicurioEndpoint = apicurio.GetEndpoint("http");
const string CcompatPath = "/apis/ccompat/v7";

kafka.WithKafkaUI(kafkaUi =>
{
    kafkaUi
        .WithEnvironment(ctx =>
        {
            ctx.EnvironmentVariables["KAFKA_CLUSTERS_0_SCHEMAREGISTRY"] =
                ReferenceExpression.Create(
                    $"http://apicurio:{apicurioEndpoint.Property(EndpointProperty.TargetPort)}{CcompatPath}");
        })
        .WaitFor(apicurio);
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
        $"{apicurioEndpoint.Url}{CcompatPath}/subjects/{Subject}/versions")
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
        $"{apicurioEndpoint.Url}{CcompatPath}/config/{Subject}")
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
        $"{apicurioEndpoint.Url}{CcompatPath}/compatibility/subjects/{Subject}/versions/latest")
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
    var resp = await http.GetAsync($"{apicurioEndpoint.Url}{CcompatPath}/subjects", ctx.CancellationToken);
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

async Task<ExecuteCommandResult> RegisterV1AndSetBackwardAsync(ExecuteCommandContext ctx)
{
    var register = await RegisterSchemaAsync("v1", ctx);
    if (register.ErrorMessage is not null)
        return register;
    // Apicurio ccompat does not enforce a default compat rule on new subjects, so
    // 02b/03b would silently pass without this. Pin the subject to BACKWARD now so
    // the rejection demo behaves as DEMO-FLOW.md describes.
    return await SetCompatibilityAsync("BACKWARD", ctx);
}

apicurio
    .WithCommand("01-register-v1", "01 · Register schema v1 (baseline)",
        RegisterV1AndSetBackwardAsync,
        Opts("POST schemas/customer-upgraded-v1.avsc → /subjects/customer-upgraded-value/versions, then PUT compatibility=BACKWARD on the subject so the rejection demo (02b/03b) is enforced.", "DatabaseArrowUp"))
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

// --- Apicurio Registry: globalId vs contentId investigation -----------------
// These commands drive registrations chosen to expose the two IDs side-by-side:
//   A1 register foo v1                 -> globalId=1, contentId=1
//   A2 add foo version with same bytes -> globalId=2, contentId=1 (shared)
//   A3 register bar with same bytes    -> globalId=3, contentId=1 (shared across artifacts)
//   A4 add foo version with v2 bytes   -> globalId=4, contentId=2 (new content)
// Each command writes the registry's full JSON response to the AppHost stdout
// so you can read globalId/contentId/version in the terminal running `aspire run`.
const string ApicurioGroup = "default";
const string ApicurioFooArtifact = "customer-foo";
const string ApicurioBarArtifact = "customer-bar";

void EmitApicurioResponse(string label, string body) =>
    Console.WriteLine($"\n--- [apicurio] {label} ---\n{body}\n");

async Task<ExecuteCommandResult> ApicurioCreateArtifactAsync(string artifactId, string schemaFile, ExecuteCommandContext ctx)
{
    var path = Path.Combine(schemasDir, schemaFile);
    if (!File.Exists(path))
        return CommandResults.Failure($"schema file not found: {path}");

    var body = await File.ReadAllTextAsync(path, ctx.CancellationToken);
    using var req = new HttpRequestMessage(
        HttpMethod.Post,
        $"{apicurioEndpoint.Url}/apis/registry/v2/groups/{ApicurioGroup}/artifacts")
    {
        Content = new StringContent(body, Encoding.UTF8, "application/json")
    };
    req.Headers.Add("X-Registry-ArtifactId", artifactId);
    req.Headers.Add("X-Registry-ArtifactType", "AVRO");

    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var respBody = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    EmitApicurioResponse($"create artifact {artifactId} from {schemaFile}", respBody);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {respBody}");
}

async Task<ExecuteCommandResult> ApicurioCreateVersionAsync(string artifactId, string schemaFile, ExecuteCommandContext ctx)
{
    var path = Path.Combine(schemasDir, schemaFile);
    if (!File.Exists(path))
        return CommandResults.Failure($"schema file not found: {path}");

    var body = await File.ReadAllTextAsync(path, ctx.CancellationToken);
    using var req = new HttpRequestMessage(
        HttpMethod.Post,
        $"{apicurioEndpoint.Url}/apis/registry/v2/groups/{ApicurioGroup}/artifacts/{artifactId}/versions")
    {
        Content = new StringContent(body, Encoding.UTF8, "application/json")
    };
    req.Headers.Add("X-Registry-ArtifactType", "AVRO");

    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var respBody = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    EmitApicurioResponse($"create version of {artifactId} from {schemaFile}", respBody);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {respBody}");
}

async Task<ExecuteCommandResult> ApicurioGetByGlobalIdAsync(int id, ExecuteCommandContext ctx)
{
    var resp = await http.GetAsync(
        $"{apicurioEndpoint.Url}/apis/registry/v2/ids/globalIds/{id}",
        ctx.CancellationToken);
    var respBody = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    EmitApicurioResponse($"GET /ids/globalIds/{id}", respBody);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {respBody}");
}

async Task<ExecuteCommandResult> ApicurioGetByContentIdAsync(int id, ExecuteCommandContext ctx)
{
    var resp = await http.GetAsync(
        $"{apicurioEndpoint.Url}/apis/registry/v2/ids/contentIds/{id}",
        ctx.CancellationToken);
    var respBody = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    EmitApicurioResponse($"GET /ids/contentIds/{id}", respBody);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {respBody}");
}

async Task<ExecuteCommandResult> ApicurioListArtifactsAsync(ExecuteCommandContext ctx)
{
    var resp = await http.GetAsync(
        $"{apicurioEndpoint.Url}/apis/registry/v2/search/artifacts",
        ctx.CancellationToken);
    var respBody = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    EmitApicurioResponse("GET /search/artifacts", respBody);
    return resp.IsSuccessStatusCode
        ? CommandResults.Success()
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}: {respBody}");
}

apicurio
    .WithCommand("A1-create-foo-v1", "A1 · Create artifact customer-foo from v1.avsc",
        ctx => ApicurioCreateArtifactAsync(ApicurioFooArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("POST /groups/default/artifacts (X-Registry-ArtifactId=customer-foo). Expect: globalId=1, contentId=1.", "DatabaseArrowUp"))
    .WithCommand("A2-add-foo-v1-dup", "A2 · Add foo version with SAME bytes",
        ctx => ApicurioCreateVersionAsync(ApicurioFooArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("POST .../customer-foo/versions with v1.avsc again. Expect: globalId=2, contentId=1 (shared with A1 — content dedup).", "DatabaseArrowUp"))
    .WithCommand("A3-create-bar-v1", "A3 · Create artifact customer-bar with SAME bytes",
        ctx => ApicurioCreateArtifactAsync(ApicurioBarArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("POST /groups/default/artifacts (X-Registry-ArtifactId=customer-bar) with v1.avsc. Expect: globalId=3, contentId=1 (still shared across artifacts).", "DatabaseArrowUp"))
    .WithCommand("A4-add-foo-v2", "A4 · Add foo version with v2.avsc",
        ctx => ApicurioCreateVersionAsync(ApicurioFooArtifact, "customer-upgraded-v2.avsc", ctx),
        Opts("POST .../customer-foo/versions with v2.avsc (different content). Expect: globalId=4, contentId=2 (new contentId).", "DatabaseArrowUp"))
    .WithCommand("A5-get-by-globalid-3", "A5 · GET /ids/globalIds/3 (= bar v1)",
        ctx => ApicurioGetByGlobalIdAsync(3, ctx),
        Opts("globalId resolves a specific (artifact, version) tuple — here, customer-bar v1 from A3.", "ArrowDownload"))
    .WithCommand("A6-get-by-contentid-1", "A6 · GET /ids/contentIds/1 (shared content)",
        ctx => ApicurioGetByContentIdAsync(1, ctx),
        Opts("contentId resolves the bytes — the v1 schema content shared by A1, A2, and A3.", "ArrowDownload"))
    .WithCommand("A7-list-artifacts", "A7 · List Apicurio artifacts",
        ApicurioListArtifactsAsync,
        Opts("GET /apis/registry/v2/search/artifacts — both customer-foo and customer-bar should appear.", "List"));

void AddApp(string name, string file) =>
    builder.AddCSharpApp(name, file)
        .WithReference(kafka).WaitFor(kafka)
        .WithEnvironment(ctx =>
        {
            ctx.EnvironmentVariables["SchemaRegistry__Url"] =
                ReferenceExpression.Create($"{apicurioEndpoint}{CcompatPath}");
        })
        .WaitFor(apicurio)
        .WithExplicitStart();

AddApp("producer-v1", "ProducerV1.cs");
AddApp("producer-v2", "ProducerV2.cs");
AddApp("producer-v2-bad", "ProducerV2Bad.cs");
AddApp("producer-v3", "ProducerV3.cs");
AddApp("consumer-v1", "ConsumerV1.cs");
AddApp("consumer-v2", "ConsumerV2.cs");
AddApp("consumer-v3", "ConsumerV3.cs");

builder.Build().Run();
