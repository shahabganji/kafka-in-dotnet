#:sdk Aspire.AppHost.Sdk@13.3.0
#:package Aspire.Hosting.AppHost@13.3.0
#:package Aspire.Hosting.Kafka@13.3.0

using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;

#pragma warning disable ASPIRECSHARPAPPS001

// =====================================================================================
// Constants
// =====================================================================================
const string Subject = "customer-upgraded-value";
const string CcompatPath = "/apis/ccompat/v7";
const string NativePath = "/apis/registry/v2";
const string SchemaContentType = "application/vnd.schemaregistry.v1+json";
const string ApicurioGroup = "default";
const string ApicurioFooArtifact = "customer-foo";
const string ApicurioBarArtifact = "customer-bar";
const string ApicurioPromotedArtifact = "customer-promoted";

static string AppHostDir([CallerFilePath] string p = "") => Path.GetDirectoryName(p)!;
var schemasDir = Path.Combine(AppHostDir(), "schemas");

// =====================================================================================
// Topology
// =====================================================================================
var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("broker");

// Apicurio Registry (API only) — exposes both API surfaces on :8080
//   ccompat   (/apis/ccompat/v7)  — used by Confluent SerDes, Kafka UI, and demo-flow commands
//   native v2 (/apis/registry/v2) — used by the A1-A7 investigation commands
//   native v3 (/apis/registry/v3) — used by the apicurio-ui SPA (same data as v2)
// In 3.x the web UI is a SEPARATE container (apicurio-registry-ui) — see apicurioUi below.
var apicurio = builder
    .AddContainer("apicurio", "quay.io/apicurio/apicurio-registry", "3.2.1")
    // Apicurio's default ccompat hash mode hashes raw bytes, but Confluent SerDes
    // sends canonical (parsed-form) bytes — leading to spurious 40403s when the
    // file content differs only in whitespace from a previously registered schema.
    .WithEnvironment("APICURIO_CCOMPAT_USE_CANONICAL_HASH", "true")
    .WithHttpEndpoint(port: 8080, targetPort: 8080, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(kafka);

var apicurioEndpoint = apicurio.GetEndpoint("http");

// Apicurio UI — separate Nginx-served SPA in 3.x. The image's entrypoint
// templates /config.js from REGISTRY_API_URL at container startup. That URL
// is consumed by the BROWSER (the SPA fetches the API directly), so it must
// be the HOST-visible URL (localhost + Aspire's allocated host port), not
// the docker-network hostname `apicurio.dev.internal:8080` that Aspire would
// substitute by default. EndpointProperty.Port resolves to the host port.
var apicurioUi = builder
    .AddContainer("apicurio-ui", "quay.io/apicurio/apicurio-registry-ui", "3.2.1")
    .WithEnvironment(ctx => ctx.EnvironmentVariables["REGISTRY_API_URL"] =
        ReferenceExpression.Create(
            $"http://localhost:{apicurioEndpoint.Property(EndpointProperty.Port)}/apis/registry/v3"))
    .WithHttpEndpoint(port: 8888, targetPort: 8080, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(apicurio)
    .WithParentRelationship(apicurio);

// One-shot bootstrap sidecar: pin the registry's GLOBAL default compatibility to
// BACKWARD so the demo behaves correctly regardless of click order. Per-subject
// overrides (command 06 = FORWARD) still apply on top — the global default is
// only the safety net for "clicked 03 before 01".
var apicurioInit = builder
    .AddContainer("apicurio-init", "curlimages/curl", "8.10.1")
    .WithEntrypoint("/bin/sh")
    .WithArgs("-c",
        "until curl -sf http://apicurio:8080/apis/registry/v2/system/info >/dev/null 2>&1; do " +
        "  echo waiting for apicurio...; sleep 1; " +
        "done && " +
        "curl -fsS -X PUT http://apicurio:8080/apis/ccompat/v7/config " +
        "  -H 'Content-Type: application/vnd.schemaregistry.v1+json' " +
        "  -d '{\"compatibility\":\"BACKWARD\"}' && echo")
    .WaitFor(apicurio)
    .WithParentRelationship(apicurio);

// One-shot sidecar: creates `customer-upgraded` with 2 partitions BEFORE any
// producer/consumer starts. Demo benefit: 2 partitions lets two consumers in the
// same group share work concurrently (rolling-upgrade scenarios show partition
// reassignment between v1/v2/v3 instances). Without this, producers create the
// topic lazily with the broker's default num.partitions=1.
// Nested under `broker` in the dashboard via WithParentRelationship.
var topicInit = builder
    .AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
    .WithEntrypoint("/bin/bash")
    .WithArgs("-c",
        "until kafka-topics --bootstrap-server broker:9093 --list >/dev/null 2>&1; do " +
        "  echo 'waiting for kafka...'; sleep 1; " +
        "done && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists " +
        "  --topic customer-upgraded --partitions 2 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --describe --topic customer-upgraded")
    .WaitFor(kafka)
    .WithParentRelationship(kafka);

// Wire Kafka UI to Apicurio's ccompat endpoint; nest it under broker in the dashboard.
kafka.WithKafkaUI(ui => ui
    .WithEnvironment(ctx => ctx.EnvironmentVariables["KAFKA_CLUSTERS_0_SCHEMAREGISTRY"] =
        ReferenceExpression.Create(
            $"http://apicurio:{apicurioEndpoint.Property(EndpointProperty.TargetPort)}{CcompatPath}"))
    .WaitFor(apicurio)
    .WithParentRelationship(kafka));

// =====================================================================================
// HTTP plumbing — single helper that all commands route through
// =====================================================================================
var http = new HttpClient();

string Ccompat(string subPath = "") => $"{apicurioEndpoint.Url}{CcompatPath}{subPath}";
string Native(string subPath = "") => $"{apicurioEndpoint.Url}{NativePath}{subPath}";

async Task<(HttpResponseMessage Resp, string Body)> SendAsync(
    HttpMethod method, string url, string? jsonBody, string contentType,
    ExecuteCommandContext ctx, params (string Key, string Value)[] headers)
{
    using var req = new HttpRequestMessage(method, url);
    if (jsonBody is not null)
        req.Content = new StringContent(jsonBody, Encoding.UTF8, contentType);
    foreach (var (k, v) in headers) req.Headers.Add(k, v);
    var resp = await http.SendAsync(req, ctx.CancellationToken);
    var body = await resp.Content.ReadAsStringAsync(ctx.CancellationToken);
    return (resp, body);
}

// Aspire 13.3: CommandResults.Success(message, result, format) renders the result
// as JSON in the dashboard's expandable command-result panel.
static ExecuteCommandResult JsonResult(HttpResponseMessage resp, string body, string successMessage) =>
    resp.IsSuccessStatusCode
        ? CommandResults.Success(successMessage, body, CommandResultFormat.Json)
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}", body, CommandResultFormat.Json);

async Task<string?> ReadSchemaAsync(string fileName, ExecuteCommandContext ctx)
{
    var path = Path.Combine(schemasDir, fileName);
    return File.Exists(path) ? await File.ReadAllTextAsync(path, ctx.CancellationToken) : null;
}

CommandOptions Opts(string description, string icon) => new()
{
    Description = description,
    IconName = icon,
    IconVariant = IconVariant.Regular,
};

// =====================================================================================
// Demo-flow commands — ccompat API
// =====================================================================================
async Task<ExecuteCommandResult> RegisterSchema(string version, ExecuteCommandContext ctx)
{
    var schema = await ReadSchemaAsync($"customer-upgraded-{version}.avsc", ctx);
    if (schema is null) return CommandResults.Failure($"schema file not found: customer-upgraded-{version}.avsc");
    var (resp, body) = await SendAsync(HttpMethod.Post, Ccompat($"/subjects/{Subject}/versions"),
        JsonSerializer.Serialize(new { schema }), SchemaContentType, ctx);
    return JsonResult(resp, body, $"Schema {version} registered");
}

async Task<ExecuteCommandResult> SetCompat(string mode, ExecuteCommandContext ctx)
{
    var (resp, body) = await SendAsync(HttpMethod.Put, Ccompat($"/config/{Subject}"),
        JsonSerializer.Serialize(new { compatibility = mode }), SchemaContentType, ctx);
    return JsonResult(resp, body, $"Compatibility = {mode}");
}

async Task<ExecuteCommandResult> CheckCompat(string version, ExecuteCommandContext ctx)
{
    var schema = await ReadSchemaAsync($"customer-upgraded-{version}.avsc", ctx);
    if (schema is null) return CommandResults.Failure($"schema file not found: customer-upgraded-{version}.avsc");
    var (resp, body) = await SendAsync(HttpMethod.Post,
        Ccompat($"/compatibility/subjects/{Subject}/versions/latest"),
        JsonSerializer.Serialize(new { schema }), SchemaContentType, ctx);
    if (!resp.IsSuccessStatusCode)
        return CommandResults.Failure($"HTTP {(int)resp.StatusCode}", body, CommandResultFormat.Json);
    var compatible = JsonDocument.Parse(body).RootElement
        .TryGetProperty("is_compatible", out var prop) && prop.GetBoolean();
    return compatible
        ? CommandResults.Success($"{version} is compatible", body, CommandResultFormat.Json)
        : CommandResults.Failure($"{version} INCOMPATIBLE", body, CommandResultFormat.Json);
}

async Task<ExecuteCommandResult> ListSubjects(ExecuteCommandContext ctx)
{
    var (resp, body) = await SendAsync(HttpMethod.Get, Ccompat("/subjects"), null, SchemaContentType, ctx);
    return JsonResult(resp, body, "Subjects");
}

// 01: register v1 + pin per-subject compat (the global rule already pinned by apicurio-init)
async Task<ExecuteCommandResult> RegisterV1AndPinBackward(ExecuteCommandContext ctx)
{
    var register = await RegisterSchema("v1", ctx);
    if (register.ErrorMessage is not null) return register;
    return await SetCompat("BACKWARD", ctx);
}

// =====================================================================================
// Apicurio investigation commands — native v2 API (globalId / contentId)
// =====================================================================================
async Task<ExecuteCommandResult> CreateArtifact(string artifactId, string schemaFile, ExecuteCommandContext ctx)
{
    var schema = await ReadSchemaAsync(schemaFile, ctx);
    if (schema is null) return CommandResults.Failure($"schema file not found: {schemaFile}");
    var (resp, body) = await SendAsync(HttpMethod.Post,
        Native($"/groups/{ApicurioGroup}/artifacts"),
        schema, "application/json", ctx,
        ("X-Registry-ArtifactId", artifactId),
        ("X-Registry-ArtifactType", "AVRO"));
    return JsonResult(resp, body, $"Created artifact '{artifactId}'");
}

async Task<ExecuteCommandResult> AddArtifactVersion(string artifactId, string schemaFile, ExecuteCommandContext ctx)
{
    var schema = await ReadSchemaAsync(schemaFile, ctx);
    if (schema is null) return CommandResults.Failure($"schema file not found: {schemaFile}");
    var (resp, body) = await SendAsync(HttpMethod.Post,
        Native($"/groups/{ApicurioGroup}/artifacts/{artifactId}/versions"),
        schema, "application/json", ctx, ("X-Registry-ArtifactType", "AVRO"));
    return JsonResult(resp, body, $"Added version to '{artifactId}'");
}

async Task<ExecuteCommandResult> GetByGlobalId(int id, ExecuteCommandContext ctx)
{
    var (resp, body) = await SendAsync(HttpMethod.Get, Native($"/ids/globalIds/{id}"), null, "application/json", ctx);
    return JsonResult(resp, body, $"globalId {id}");
}

async Task<ExecuteCommandResult> GetByContentId(int id, ExecuteCommandContext ctx)
{
    var (resp, body) = await SendAsync(HttpMethod.Get, Native($"/ids/contentIds/{id}"), null, "application/json", ctx);
    return JsonResult(resp, body, $"contentId {id}");
}

async Task<ExecuteCommandResult> ListArtifacts(ExecuteCommandContext ctx)
{
    var (resp, body) = await SendAsync(HttpMethod.Get, Native("/search/artifacts"), null, "application/json", ctx);
    return JsonResult(resp, body, "Artifacts");
}

// =====================================================================================
// Wire commands to resources
// =====================================================================================
// Demo narrative:
//   01            register v1                 (baseline)
//   02 / 03       try v2-bad                  → registry rejects (breaks v1 contract)
//   04 / 05       try v2                      → registry accepts (non-breaking evolution)
//   06            switch to FORWARD compat
//   07 / 08       try v3                      → producer-first evolution
//   09            reset to BACKWARD
//   99            list subjects               (sanity check)
// Both v2-bad and v2 are evaluated against v1 — the baseline — because v2 isn't
// registered until step 05. After 05, "latest" becomes v2 and v3 compares to it.
apicurio
    .WithCommand("01-register-v1", "01 · Register schema v1 (baseline)",
        RegisterV1AndPinBackward,
        Opts("Registers v1 + pins per-subject compat=BACKWARD. Run first.", "DatabaseArrowUp"))
    .WithCommand("02-check-v2-bad", "02 · Check v2-bad compatibility (vs v1) — should FAIL",
        ctx => CheckCompat("v2-bad", ctx),
        Opts("v2-bad makes Region required with no default — breaks v1's contract. Expect: is_compatible=false.",
            "DismissCircle"))
    .WithCommand("03-register-v2-bad", "03 · Try to register v2-bad — should FAIL",
        ctx => RegisterSchema("v2-bad", ctx),
        Opts("Registry enforces BACKWARD against v1 → expect HTTP 409 Conflict.", "DismissCircle"))
    .WithCommand("04-check-v2", "04 · Check v2 compatibility (vs v1)",
        ctx => CheckCompat("v2", ctx),
        Opts("v2 adds Region as nullable union, default null — non-breaking. Expect: is_compatible=true.", "Checkmark"))
    .WithCommand("05-register-v2", "05 · Register schema v2",
        ctx => RegisterSchema("v2", ctx),
        Opts("BACKWARD-compatible evolution of v1. After this, latest = v2.", "DatabaseArrowUp"))
    .WithCommand("06-set-forward", "06 · Set compatibility = FORWARD",
        ctx => SetCompat("FORWARD", ctx),
        Opts("PUT compatibility=FORWARD on subject — switches the rule before the producer-first hop.", "ArrowSync"))
    .WithCommand("07-check-v3", "07 · Check v3 compatibility (vs v2)",
        ctx => CheckCompat("v3", ctx),
        Opts("Verifies v3 is FORWARD-compatible with v2 (latest).", "Checkmark"))
    .WithCommand("08-register-v3", "08 · Register schema v3",
        ctx => RegisterSchema("v3", ctx),
        Opts("v3 adds LoyaltyPoints with default 0 — FORWARD-compatible with v2.", "DatabaseArrowUp"))
    .WithCommand("09-reset-backward", "09 · Reset compatibility = BACKWARD",
        ctx => SetCompat("BACKWARD", ctx),
        Opts("Restores subject to BACKWARD for the next clean run.", "ArrowReset"))
    .WithCommand("99-list-subjects", "99 · List subjects",
        ListSubjects,
        Opts("GET /subjects — quick sanity check.", "List"));

// Synthetic resource that hosts the A-commands as a separate dashboard menu,
// nested under apicurio. Has no lifecycle, no endpoints — just a name + parent.
var apicurioInvestigation = builder
    .AddResource(new ApicurioInvestigationResource("apicurio-investigation"))
    .WithParentRelationship(apicurio);

// Investigation flow:
//   A1   foo v1                            → globalId=1, contentId=1
//   A2   foo v1 (dup bytes)                → globalId=2, contentId=1
//   A3   bar v1                            → globalId=3, contentId=1 (shared across artifacts)
//   A3b  promoted v1 (separate file)       → globalId=4, contentId=1 (separate file, same canonical content)
//   A4   foo v2                            → globalId=5, contentId=2 (different bytes)
apicurioInvestigation
    .WithCommand("A1-foo-v1", "A1 · Create customer-foo from v1.avsc",
        ctx => CreateArtifact(ApicurioFooArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("Expect: globalId=1, contentId=1.", "DatabaseArrowUp"))
    .WithCommand("A2-foo-v1-dup", "A2 · Add foo version with SAME bytes",
        ctx => AddArtifactVersion(ApicurioFooArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("Expect: globalId=2, contentId=1 (shared with A1 — content dedup).", "DatabaseArrowUp"))
    .WithCommand("A3-bar-v1", "A3 · Create customer-bar with SAME bytes",
        ctx => CreateArtifact(ApicurioBarArtifact, "customer-upgraded-v1.avsc", ctx),
        Opts("Expect: globalId=3, contentId=1 (shared across artifacts).", "DatabaseArrowUp"))
    .WithCommand("A3b-promoted-v1", "A3b · Create customer-promoted from a SEPARATE FILE",
        ctx => CreateArtifact(ApicurioPromotedArtifact, "customer-promoted-v1.avsc", ctx),
        Opts("Different file, same canonical content. Expect: globalId=4, contentId=1.", "DatabaseArrowUp"))
    .WithCommand("A4-foo-v2", "A4 · Add foo version with v2.avsc",
        ctx => AddArtifactVersion(ApicurioFooArtifact, "customer-upgraded-v2.avsc", ctx),
        Opts("Different content. Expect: globalId=5, contentId=2.", "DatabaseArrowUp"))
    .WithCommand("A5-globalid-3", "A5 · GET /ids/globalIds/3 (= bar v1)",
        ctx => GetByGlobalId(3, ctx),
        Opts("globalId resolves a (artifact, version) tuple — bar v1 from A3.", "ArrowDownload"))
    .WithCommand("A6-contentid-1", "A6 · GET /ids/contentIds/1 (shared content)",
        ctx => GetByContentId(1, ctx),
        Opts("contentId resolves the bytes shared by A1, A2, A3, and A3b.", "ArrowDownload"))
    .WithCommand("A7-list-artifacts", "A7 · List Apicurio artifacts",
        ListArtifacts,
        Opts("GET /search/artifacts — foo, bar, and promoted should all appear.", "List"));

// =====================================================================================
// Producer / consumer apps (all .WithExplicitStart() — driven from the dashboard)
// =====================================================================================
void AddApp(string name, string file) =>
    builder.AddCSharpApp(name, file)
        .WithReference(kafka).WaitFor(kafka)
        .WaitForCompletion(apicurioInit)
        .WaitForCompletion(topicInit)
        .WithEnvironment(ctx => ctx.EnvironmentVariables["SchemaRegistry__Url"] =
            ReferenceExpression.Create($"{apicurioEndpoint}{CcompatPath}"))
        .WithExplicitStart();

AddApp("producer-v1", "ProducerV1.cs");
AddApp("producer-v2", "ProducerV2.cs");
AddApp("producer-v2-bad", "ProducerV2Bad.cs");
AddApp("producer-v3", "ProducerV3.cs");
AddApp("consumer-v1", "ConsumerV1.cs");
AddApp("consumer-v2", "ConsumerV2.cs");
AddApp("consumer-v3", "ConsumerV3.cs");

builder.Build().Run();

// =====================================================================================
// Types
// =====================================================================================
// Synthetic resource — exists only to host the A1-A7 investigation commands in
// a separate dashboard menu. No lifecycle, no endpoints, no annotations beyond
// the parent relationship.
sealed class ApicurioInvestigationResource(string name) : Resource(name);