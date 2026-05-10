# 04 — Schema Registry + Schema Evolution (Avro)

**Aspire stack:** Kafka + Apicurio Registry (ccompat mode) + Apicurio UI + Kafka UI + two one-shot sidecars (`topic-init`, `apicurio-init`) + Aspire Dashboard.

Examples 01–03 agreed on the wire shape by convention — producer and consumer happened to use compatible types. That doesn't survive past one team or one deployment. This example puts a **schema registry** between the two, uses **Avro** as the format, and walks the `customer-upgraded` topic through three concrete schema versions so the audience can *see* backward- and forward-compatibility in action.

## What this example is about

- Show that a schema registry is the contract surface between producer and consumer — not the topic, not your shared NuGet package.
- Walk the `customer-upgraded-value` subject through `v1 → v2` under **BACKWARD** compatibility (consumer upgrades first), then `v2 → v3` under **FORWARD** (producer upgrades first), and demonstrate live what each rule does and does not allow.
- Use **Apicurio Registry** in its **Confluent-compatible (`/apis/ccompat/v7`) mode** with the same `Confluent.SchemaRegistry.Serdes.Avro` client — same wire format, one interop quirk worth flagging.
- Investigate Apicurio's two server-side IDs side-by-side — `globalId` (per-version) vs `contentId` (per canonical bytes) — through a separate, grouped command menu in the dashboard.

> Back reference: producers and consumers reuse the patterns established in **example 01** (durability knobs, `await`-vs-callback) and **example 03** (consume-and-commit shape).
>
> Forward reference: topic design, partition count vs. retention, and naming conventions land in **example 05**.

## Patterns demonstrated

### Apicurio in ccompat mode + the canonical-hash escape hatch

Apicurio serves two HTTP APIs on the same port:

| Endpoint | Used by |
|---|---|
| `/apis/ccompat/v7` | `Confluent.SchemaRegistry.Serdes.Avro`, Kafka UI, demo-flow commands `01–99` |
| `/apis/registry/v2` | The `A1–A7` investigation commands (globalId / contentId / artifact CRUD) |

```csharp
var apicurio = builder.AddContainer("apicurio", "quay.io/apicurio/apicurio-registry", "3.2.1")
    // Confluent SDK's LookupSchema posts the embedded schema and expects canonical
    // (parsed-form) comparison. Default ccompat hashes raw bytes, so producers
    // with AutoRegisterSchemas=false fail with 40403 even after registering the
    // same schema from a differently-formatted .avsc file.
    .WithEnvironment("APICURIO_CCOMPAT_USE_CANONICAL_HASH", "true")
    .WithHttpEndpoint(port: 8080, targetPort: 8080, name: "http")
    .WaitFor(kafka);
```

This isn't optional — without `APICURIO_CCOMPAT_USE_CANONICAL_HASH=true`, the Confluent SerDes' `LookupSchema` call routinely fails against an already-registered schema if the bytes differ in formatting. Real-world interop quirk; mention it on the demo.

### Avro `SpecificRecord` serialization with the Confluent SerDes

```csharp
using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

using var producer = new ProducerBuilder<string, CustomerUpgraded>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<CustomerUpgraded>(
        registry,
        new AvroSerializerConfig { AutoRegisterSchemas = true }))
    .Build();
```

The wire format is Confluent's standard 5-byte prefix: `0x00` magic byte + 4-byte big-endian schema id (= Apicurio `globalId` when running through ccompat). On the consumer side, `AvroDeserializer<T>` fetches the *writer*'s schema by id and resolves it against the consumer's *reader* schema using Avro's compatibility rules.

> `AvroDeserializer` is async-first. Wrap it with `.AsSyncOverAsync()` from `Confluent.Kafka.SyncOverAsync` for the standard sync `Consume()` loop.

### `AutoRegisterSchemas = true` — convenient default, real anti-pattern

Every producer in this demo sets `AutoRegisterSchemas = true`. That's deliberate for the demo — the registry behaves as the only contract surface, no registration ceremony. **In production, set it to `false`** and drive registration from CI or dashboard commands.

`ProducerV2Bad.cs` keeps `AutoRegisterSchemas = true` *on purpose* so the BACKWARD violation surfaces as a registry-rejected `HTTP 409` rather than a less-obvious "schema not found" later down the line.

### `globalId` vs `contentId` — Apicurio's two IDs

Apicurio assigns two ids on every artifact registration:

- **`globalId`** — unique per (artifact, version). Always increments. This is what `Confluent.SchemaRegistry.Serdes` writes into the Confluent wire format (as the "schema id").
- **`contentId`** — assigned per *canonical-Avro byte sequence*. Two artifacts whose canonical schemas are identical share a `contentId`.

The `A1–A7` investigation commands (grouped under their own `apicurio-investigation` resource — see below) make this concrete:

```
A1   customer-foo v1                       → globalId=1, contentId=1
A2   customer-foo v1 (dup bytes)           → globalId=2, contentId=1   (same content)
A3   customer-bar v1                       → globalId=3, contentId=1   (shared across artifacts)
A3b  customer-promoted v1 (separate file)  → globalId=4, contentId=1   (different file, same canonical content)
A4   customer-foo v2                       → globalId=5, contentId=2   (different bytes → new contentId)
```

`A3b` makes the point cleanly: a *different file* whose canonical Avro form is identical still gets the existing `contentId`. The registry hashes the parsed schema, not the source bytes.

> **Note on globalIds**: Apicurio's `globalId` is a registry-wide monotonic counter, not per-artifact. The numbers above (1-5) assume a fresh registry. If you ran the schema-evolution flow first (`01`-`99` consume globalIds 1, 2, 3 for v1/v2/v3 of `customer-upgraded-value`), the A-flow numbers shift by 3 — A1 starts at globalId=4. The `contentId` sharing pattern holds regardless. For the cleanest demo, restart `aspire run` between the two flows or run the A-commands first.

#### Can the SDK be told which ID to use?

**Short answer: no, not from .NET.**

Confluent's wire format (which `Confluent.SchemaRegistry.Serdes.Avro` produces and consumes) is rigid:

```
┌──────────┬─────────────────────┬──────────────────┐
│ 0x00     │ schema id (int32)   │ Avro payload     │
│ magic    │ big-endian          │                  │
└──────────┴─────────────────────┴──────────────────┘
```

That single 4-byte field is whatever the registry returned at register-time. Against Apicurio's `/apis/ccompat/v7`, the value is the `globalId` — and there is no `contentId` slot in this wire format. Confluent's SerDes never read or write `contentId`, and there's no flag to flip.

**KafkaFlow** uses the same Confluent SerDes under the hood (via `KafkaFlow.Serializer.SchemaRegistry.ConfluentAvro`), so the answer is identical: `globalId` only.

**Apicurio's native Java SDK** (`io.apicurio.registry.serde.avro.AvroKafkaSerializer`) does have a knob — `apicurio.registry.use-id` accepts `globalId` (default) or `contentId` — because Apicurio's *native* wire format has more flexibility than Confluent's. But Apicurio doesn't ship a .NET SDK, so this is unreachable from C#.

**Practically, for the talk:** `contentId` is a server-side dedup/lookup mechanism inside Apicurio. It's how the registry shares storage and how operators investigate "which schemas are actually the same." Clients using ccompat only ever see `globalId` — the wire format simply doesn't carry `contentId`. If you wanted `contentId` in messages, you'd have to write a custom serializer that uses Apicurio's native API (`/apis/registry/v2/ids/contentIds/{id}`) and a non-Confluent wire format. Worth saying out loud during the demo so audience members don't go looking for a config flag that doesn't exist.

### Aspire 13.3 dashboard commands as the demo runner

Demo flow lives in `WithCommand` entries on the AppHost, not in shell scripts. Two 13.3 features pull a lot of weight here:

**Command result data** — `CommandResults.Success(message, result, CommandResultFormat.Json)` surfaces the registry's HTTP response body in the dashboard's command-result panel. Click a command, expand the result, see the JSON. No tabbing to a terminal to read globalId / contentId values.

```csharp
static ExecuteCommandResult JsonResult(HttpResponseMessage resp, string body, string successMessage) =>
    resp.IsSuccessStatusCode
        ? CommandResults.Success(successMessage, body, CommandResultFormat.Json)
        : CommandResults.Failure($"HTTP {(int)resp.StatusCode}", body, CommandResultFormat.Json);
```

**Resource grouping for menus** — Aspire renders one command menu per resource, with no native sub-menu API. To split the 18 commands into two visually-distinct menus, the A-commands attach to a *synthetic* resource nested under `apicurio`:

```csharp
sealed class ApicurioInvestigationResource(string name) : Resource(name);

var apicurioInvestigation = builder
    .AddResource(new ApicurioInvestigationResource("apicurio-investigation"))
    .WithParentRelationship(apicurio);

apicurioInvestigation
    .WithCommand("A1-create-foo-v1", ...)
    .WithCommand(...);
```

The synthetic resource has no lifecycle, no endpoints — just a name and a parent. The dashboard treats it as a child of `apicurio` and renders its command list as a separate dropdown.

### Per-app `WithExplicitStart()`

Every producer/consumer is registered with `.WithExplicitStart()`. Only Kafka + Apicurio + Kafka UI auto-run. The narrative is driven by start/stop from the dashboard.

### Apicurio UI as a separate container

In Apicurio Registry 3.x the web UI is **no longer bundled with the API server** — it ships as a separate `apicurio-registry-ui` image, an Nginx-served SPA. The AppHost adds it as a child of `apicurio` and points it at the API via the `REGISTRY_API_URL` environment variable. Because the SPA fetches the API directly from the **browser**, the URL must be the host-visible one (Aspire's allocated host port), not the docker-network hostname:

```csharp
var apicurioUi = builder
    .AddContainer("apicurio-ui", "quay.io/apicurio/apicurio-registry-ui", "3.2.1")
    .WithEnvironment(ctx => ctx.EnvironmentVariables["REGISTRY_API_URL"] =
        ReferenceExpression.Create(
            $"http://localhost:{apicurioEndpoint.Property(EndpointProperty.Port)}/apis/registry/v3"))
    .WithHttpEndpoint(port: 8888, targetPort: 8080, name: "http")
    .WithExternalHttpEndpoints()
    .WaitFor(apicurio)
    .WithParentRelationship(apicurio);
```

The UI templates `config.js` from this env var at container startup. Apicurio's API exposes appropriate CORS headers, so the cross-origin call from `localhost:8888` (UI) to `localhost:8080` (API) works without further configuration.

In the dashboard, the `apicurio-ui` resource has its own clickable endpoint URL — open it and you'll see the Apicurio Studio interface. Each artifact's version row exposes both `globalId` and `contentId` in the metadata panel — useful when the audience wants to confirm "the contentId really is shared across these four globalIds."

### `apicurio-init` sidecar — global compatibility safety net

A one-shot `curlimages/curl` container waits for Apicurio's API to be reachable, then PUTs `compatibility=BACKWARD` to `/apis/ccompat/v7/config` (the **global** default). Without this, Apicurio's global default is `NONE` — if the demo presenter clicks `03 · Try to register v2-bad` before clicking `01`, no rule is enforced and the bad schema slips through. With the global default pinned, even out-of-order clicks get the rejection. Per-subject overrides (command `06 · Set compatibility = FORWARD`) still work normally — they layer on top of the global default.

Nested under `apicurio` in the dashboard via `WithParentRelationship(apicurio)` so it's visible as a child resource that ran-and-exited.

### `topic-init` sidecar — `customer-upgraded` with 2 partitions, before any producer

By default Kafka's `auto.create.topics.enable` creates a topic on first publish with `num.partitions=1`. That's a problem for this demo: with only one consumer instance ever active per partition, you can't show the realistic "rolling upgrade with `consumer-v1` and `consumer-v2` in the same group sharing partition load." A second one-shot sidecar fixes that:

```csharp
var topicInit = builder
    .AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
    .WithEntrypoint("/bin/bash")
    .WithArgs("-c",
        "until kafka-topics --bootstrap-server broker:9093 --list >/dev/null 2>&1; do sleep 1; done && " +
        "kafka-topics --bootstrap-server broker:9093 --create --if-not-exists " +
        "  --topic customer-upgraded --partitions 2 --replication-factor 1 && " +
        "kafka-topics --bootstrap-server broker:9093 --describe --topic customer-upgraded")
    .WaitFor(kafka)
    .WithParentRelationship(kafka);
```

`AddApp` chains `.WaitForCompletion(topicInit)` so every producer/consumer blocks at start until the topic exists with the right partition count. Idempotent (`--if-not-exists`), nested under `broker` in the dashboard alongside `kafka-ui`.

### Single consumer group across all versions — the realistic rolling-upgrade pattern

`ConsumerV1.cs`, `ConsumerV2.cs`, and `ConsumerV3.cs` all use the same `GroupId = "customer-upgraded-consumer"`. That's deliberate — in production you don't change the group id when you upgrade your consumers; doing so would reset all the committed offsets and reprocess history. Sharing the group means:

- During a rolling upgrade, a `consumer-v1` and a `consumer-v2` instance are members of the same group simultaneously. The broker assigns each one some of the topic's partitions. v1-flavored messages on a v1's partition decode normally; v2-flavored messages on a v2's partition decode normally; the wrong-path crashes happen only when a v1 instance ends up reading a v2-flavored message (or vice versa) on a partition it owns.
- The 2-partition topic created by `topic-init` lets two consumer instances share work concurrently — the natural shape of a rolling upgrade.
- Stop one instance → broker rebalances → survivor takes over its partition. With cooperative-sticky (see below), only the moving partitions are revoked.

### Consumer ergonomics for live demos — five small tweaks that matter

Out of the box, the standard `Confluent.Kafka` consume loop has rough edges that are invisible in unit tests but glaring during a live talk. Each consumer file has five additive tweaks targeting these:

```csharp
// 1. Force AutoFlush stdout. Default is block-buffered when stdout is redirected
//    to a pipe (which Aspire/DCP does). The synchronous Consume() loop never yields
//    long enough for the runtime to flush, so log lines disappear into a 4 KB buffer
//    and the audience watches a "frozen" consumer until the process exits.
Console.SetOut(new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true });

// 2. Handle SIGTERM (Aspire's "Stop" signal). Without this, the .NET runtime kills
//    the process WITHOUT running the finally block — so consumer.Close() never
//    sends LeaveGroup, and the broker waits the full SessionTimeoutMs before
//    rebalancing. Click "Stop" in the dashboard goes from ~45 s to ~50 ms.
using var sigTerm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
{
    ctx.Cancel = true;
    cts.Cancel();
});

var config = new ConsumerConfig
{
    BootstrapServers           = bootstrap,
    GroupId                    = "customer-upgraded-consumer",
    EnableAutoCommit           = false,
    AutoOffsetReset            = AutoOffsetReset.Earliest,
    // 3. Cooperative-sticky rebalancing. Each rebalance only revokes the
    //    partitions that need to move, instead of the eager "stop the world"
    //    style that pauses every consumer in the group simultaneously.
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
    // 4. Defense-in-depth for SIGKILL / OOM / panic — anywhere the SIGTERM
    //    path can't run. Drops the worst-case detection from 45 s to ~6 s.
    SessionTimeoutMs           = 6000,    // default 45000
    HeartbeatIntervalMs        = 2000,    // must be < SessionTimeoutMs / 3
};

// 5. Tolerate the rebalance race on commit. Two back-to-back rebalances
//    (e.g. stop+start the same consumer quickly) can leave an in-flight
//    Commit() with a stale generation id; broker rejects with IllegalGeneration.
//    The protocol auto-recovers — next Consume() picks up the new generation —
//    so just log and continue instead of crashing the consumer.
try
{
    consumer.Commit(result);
}
catch (KafkaException ex) when (
    ex.Error.Code == ErrorCode.IllegalGeneration ||
    ex.Error.Code == ErrorCode.UnknownMemberId ||
    ex.Error.Code == ErrorCode.RebalanceInProgress)
{
    Console.WriteLine($"[rebalance] commit skipped — {ex.Error.Code}");
}
```

None of these are schema-registry concerns — they're the kind of operational details you discover the first time you use Aspire's Stop button on a Confluent consumer in front of an audience. They're additive to the schema-evolution lesson, not a substitute for it.

## Anti-patterns / pitfalls

- **`AutoRegisterSchemas = true` in production.** Convenient for local dev; in prod it lets any service silently register a schema that breaks a downstream consumer. Set it to `false` everywhere outside dev and drive registration from CI / dashboard commands.
- **Hand-editing the generated Avro class.** The next regen wipes your edits. Wrap the generated type if you need custom behavior; don't mutate it.
- **Changing compatibility mode to `NONE` to unblock a deploy.** That's the fire alarm, not the fire exit. If you need a breaking change, version the topic (`customer-upgraded-v2`) and run both until consumers migrate.
- **Treating `BACKWARD` as replayable.** `BACKWARD` says new consumers can read old data — it does *not* say old consumers can read new data. Long-retention topics with lagging consumers want `FULL` (or `FORWARD` if producers upgrade first).
- **Confusing "registry says OK" with "deploy in any order is OK."** The compatibility mode constrains the *shape of the change*, not the *rollout order*. Under BACKWARD it's still on you to upgrade consumers before producers; under FORWARD it's the reverse. The demo's wrong-path tests (producer-v2 + consumer-v1 / producer-v2 + consumer-v3) crash the consumer with `Avro.AvroException: Schema mismatch` to make this concrete.
- **Avro compatibility ≠ semantic compatibility.** Even when Avro accepts a change (e.g. renaming `Source` → `Region` while making both optional), the field that v1 callers still consult by name will silently disappear from new messages. The registry can't catch semantic regressions — that's still on review.
- **Hot-deploying a schema change that only the registry knows about.** If the application code still has the old shape, the serializer rejects the new field on the way in. Registry and code evolve together.
- **Mixing formats on one topic.** Each message carries a schema id, but no .NET deserializer dispatches across formats. Pick one format per topic.
- **Default ccompat hash mode without `APICURIO_CCOMPAT_USE_CANONICAL_HASH=true`** when using `Confluent.SchemaRegistry.Serdes.Avro` against Apicurio. Producers with `AutoRegisterSchemas=false` will fail with `40403` even after a successful schema registration if the bytes differ in formatting.
- **Two registry APIs in one production app.** This demo uses both `/apis/ccompat/v7` (for Confluent SerDes) and `/apis/registry/v2` (for the investigation commands). That's a teaching split, not a production pattern — pick one and stick to it.
- **Block-buffered stdout under Aspire/DCP.** When .NET detects stdout is redirected to a pipe (not a TTY), it switches to *block* buffering. A synchronous `Consume()` loop never yields long enough to flush, so `Console.WriteLine` output piles up in a 4 KB buffer and the consumer looks frozen in `aspire logs`. Producers don't hit this because `await ProduceAsync` yields. Fix: `Console.SetOut(new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true });` at the top of each consumer.
- **Ignoring SIGTERM in console-app consumers.** `Console.CancelKeyPress` only fires on SIGINT (Ctrl-C). Aspire's "Stop" sends SIGTERM, which the .NET runtime handles by killing the process *before* the `finally` block runs. The consumer never calls `Close()`, never sends `LeaveGroup`, and the broker waits the full `SessionTimeoutMs` (default 45 s) before rebalancing. Use `PosixSignalRegistration.Create(PosixSignal.SIGTERM, ...)`.
- **Crashing the consumer on `IllegalGeneration` / `UnknownMemberId` / `RebalanceInProgress`.** These are *expected* during back-to-back rebalances — they mean the consumer's cached generation id is stale because the group rebalanced. The protocol auto-recovers on the next `Consume()`. Treat them as benign, log a one-line `[rebalance] commit skipped` and keep going.
- **Lazy topic creation with default 1 partition.** Without a `topic-init` sidecar, the topic is created on first publish with `num.partitions=1` (the broker default). One partition means at most one active consumer per group — concurrent v1+v2 consumers for the rolling-upgrade demo become impossible to show. Pre-create with the partition count you actually need.

## Evolution story

Subject: `customer-upgraded-value`. Schemas are deliberately constructed so v1→v2 is **BACKWARD-only** and v2→v3 is **FORWARD-only** — that way the *upgrade ordering* rule is observable in the demo, not just nominal.

```
v1 (baseline)          v2 (BACKWARD-only with v1)       v3 (FORWARD-only with v2)
---------------------  -------------------------------  -----------------------------------
CustomerId : string    CustomerId : string              CustomerId : string
UpgradedAt : long      UpgradedAt : long                UpgradedAt : long
Tier       : string    Tier       : string              Tier          : string
Source     : string    Region     : string?             LoyaltyPoints : long
  (required)             default null                     (required, no default)
```

| Transition | Allowed by | What changed | Why ordering matters |
|---|---|---|---|
| v1 → v2 | BACKWARD | Removes **required** `Source`, adds optional `Region` | v1 reader needs `Source` (no default); v2 producer doesn't write it → **v1 reader breaks on v2 messages** ⇒ **consumers must upgrade first** |
| v2 → v3 | FORWARD  | Adds **required** `LoyaltyPoints` (no default), removes optional `Region` | v3 reader needs `LoyaltyPoints` (no default); v2 producer doesn't write it → **v3 reader breaks on v2 messages** ⇒ **producers must upgrade first** |
| v2-bad | — | Same as v2 but `Region` is required (no default) | Rejected at registration: BACKWARD check fails because v1 doesn't write Region and v2-bad has no default → HTTP 409 |

Record name + namespace (`Contracts.CustomerUpgraded`) stay constant across all three versions — that's the registry's notion of "same schema evolving."

### The upgrade-ordering rule, demonstrated

The registry mode says **what changes are safe**; it does not enforce **the rollout order**. That's on the team. The demo lets you see both directions:

**BACKWARD (consumer-first):**

```
✓ producer-v1 + consumer-v2  →  consumer-v2 reads v1 data: skips Source, defaults Region to null
✗ producer-v2 + consumer-v1  →  consumer-v1 CRASHES on first v2 message:
                                Avro.AvroException: Schema mismatch.
                                  Reader: {... Source: required string ...}
                                  Writer: {... Region: ["null","string"], default null ...}
```

**FORWARD (producer-first):**

```
✓ producer-v3 + consumer-v2  →  consumer-v2 reads v3 data: skips LoyaltyPoints, defaults Region to null
✗ producer-v2 + consumer-v3  →  consumer-v3 CRASHES on first v2 message:
                                Avro.AvroException: Schema mismatch.
                                  Reader: {... LoyaltyPoints: required long ...}
                                  Writer: {... Region: ["null","string"], default null ...}
```

The crash propagates as `Confluent.Kafka.ConsumeException: Local: Value deserialization error` wrapping the `Avro.AvroException`. The `Consume()` loop in each consumer doesn't catch it, so the consumer process exits and shows up as **failed** in the Aspire dashboard — the most visible possible signal that "you upgraded in the wrong order."

## Demo flow

Two command menus drive everything from the Aspire dashboard:

**`apicurio` resource — schema-evolution flow (`01` through `99`):**

The narrative shows the *rejection first* — v2-bad breaks v1's contract — then the accepted evolution to v2, then v2 → v3 under FORWARD. Both v2-bad and v2 (good) are evaluated against v1 because v2 isn't registered until step `05`.

```
01  Register schema v1 (baseline) + pin compatibility = BACKWARD
02  Check v2-bad compatibility (vs v1)             → expect INCOMPATIBLE
03  Try to register v2-bad                         → expect HTTP 409
04  Check v2 compatibility (vs v1)                 → expect compatible
05  Register schema v2                             → latest = v2
06  Set compatibility = FORWARD
07  Check v3 compatibility (vs v2)                 → expect compatible
08  Register schema v3
09  Reset compatibility = BACKWARD
99  List subjects                                  → sanity check
```

**`apicurio-investigation` resource (nested under `apicurio` in the dashboard) — globalId / contentId investigation:**

```
A1   Create foo v1                                → globalId=1, contentId=1
A2   Add foo version with same bytes              → globalId=2, contentId=1
A3   Create bar with same bytes                   → globalId=3, contentId=1
A3b  Create promoted from a SEPARATE file         → globalId=4, contentId=1
A4   Add foo version with v2 bytes                → globalId=5, contentId=2
A5   GET /ids/globalIds/3                         → resolves to bar v1
A6   GET /ids/contentIds/1                        → resolves to the shared v1 bytes
A7   List Apicurio artifacts
```

Each command's result panel in the dashboard shows the registry's HTTP response body as JSON — no need to tab to a terminal. The stdout `EmitApicurioResponse` calls remain as a grep-friendly fallback.

In one breath for the schema-evolution flow:

1. `aspire run` → click `01` → start `producer-v1` + `consumer-v1`. Both run cleanly.
2. **Rejection demo**: click `02`, then `03` (compat check + register attempt both fail). Optionally start `producer-v2-bad` to watch the producer crash on its first publish (HTTP 409 from registry).
3. **BACKWARD evolution (consumer-first)**: click `04`, then `05` (v2 registered). With 2 partitions in `customer-upgraded` and the shared `customer-upgraded-consumer` group, you have two ways to roll the consumer side:
   - **Realistic rolling upgrade**: leave `consumer-v1` running, *also* start `consumer-v2`. The group rebalances; each owns one partition. Both decode v1 messages cleanly (consumer-v2 fills `Region` with default null). Then stop `consumer-v1`; consumer-v2 takes both partitions.
   - **Simple replace**: stop `consumer-v1`, start `consumer-v2`. Same destination state in fewer clicks.
   Then stop `producer-v1`, start `producer-v2`. The pair runs on v2.
4. **Wrong BACKWARD order (optional teaching beat)**: with v2 registered, leave `consumer-v1` running and start `producer-v2` *first*. `consumer-v1` reads its v1 backlog OK, then crashes on the first v2 message — `Avro.AvroException: Schema mismatch`. The consumer goes red in the dashboard. Stop `producer-v2`, restart `consumer-v1` to clear it.
5. **FORWARD evolution (producer-first)**: click `06` (mode → FORWARD), then `07`, then `08` (v3 registered). Now stop `producer-v2`, start `producer-v3` — `consumer-v2` keeps reading. Then stop `consumer-v2`, start `consumer-v3`.
6. **Wrong FORWARD order (optional)**: with v3 registered, leave `consumer-v3` running and start `producer-v2`. `consumer-v3` reads its v3 backlog OK, then crashes on the first v2 message with the same `Avro.AvroException`.
7. Click `09` to reset compat. `99` lists subjects.

Inspect the topic in Kafka UI — every message carries a schema id in the 5-byte prefix, and the UI resolves to the right version via the registry.

## Files in this demo

- `AppHost.cs` — Aspire orchestration + custom commands + two one-shot init sidecars (`topic-init` under `broker`, `apicurio-init` under `apicurio`). The `apicurio` resource holds the schema-evolution commands `01–99`; the synthetic `apicurio-investigation` resource (also nested under `apicurio`) holds the `A1–A7` globalId/contentId commands. `kafka-ui` is also nested under `broker`.
- `ProducerV1.cs`, `ProducerV2.cs`, `ProducerV2Bad.cs`, `ProducerV3.cs`, `ConsumerV1.cs`, `ConsumerV2.cs`, `ConsumerV3.cs` — file-based apps, one per schema version (plus the deliberately-broken v2-bad). The Avro-generated `Contracts.CustomerUpgraded` class is inlined at the bottom of each file — file-based programs are single-compilation-unit, so there is no cross-variant collision.
- `schemas/customer-upgraded-v{1,2,3}.avsc`, `schemas/customer-upgraded-v2-bad.avsc`, `schemas/customer-promoted-v1.avsc` — source of truth for every registered schema. `customer-promoted-v1.avsc` is byte-different from `customer-upgraded-v1.avsc` only in filename — same canonical Avro form, registered under a different artifact id to demonstrate `contentId` sharing.
- `generated/CustomerUpgradedV{1,2,3}.cs` — reference copies of the `avrogen` output, kept in-tree for diff visibility. The runtime uses the inlined copies; regen via `scripts/generate-avro-classes.sh` and paste the new body into the variant files.
- `scripts/generate-avro-classes.sh` — installs `Apache.Avro.Tools` as a global `dotnet` tool and runs `avrogen` for each schema. Build-time only; not a dashboard command.

## References

- [Apicurio Registry — project site & docs](https://www.apicur.io/registry/)
- [Apicurio Registry — GitHub](https://github.com/apicurio/apicurio-registry)
- [Confluent — Schema Evolution and Compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Confluent — Schema Registry REST API reference](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [Apache Avro — Specification (schema resolution, defaults)](https://avro.apache.org/docs/current/specification/)
- [`Confluent.SchemaRegistry.Serdes.Avro` on NuGet](https://www.nuget.org/packages/Confluent.SchemaRegistry.Serdes.Avro)
- [`Apache.Avro.Tools` on NuGet (`dotnet avrogen`)](https://www.nuget.org/packages/Apache.Avro.Tools)
- [Aspire — .NET Aspire documentation](https://learn.microsoft.com/dotnet/aspire/)
- [Laila Bougria — The Ugly Truth About Event-Driven](https://www.youtube.com/watch?v=6TCbJtPnits)
- [Martin Fowler — Evolving Publisher Partner Integration](https://martinfowler.com/articles/evolving-publisher-partner-integration.html)
