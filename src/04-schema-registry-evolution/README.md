# Demo 3 — Schema Registry + Schema Evolution (Avro)

> Story reference: [dry-run/STORY.md §9](../../STORY.md)
> Canonical specs:
> - [src/04-schema-registry/README.md](../../../../src/04-schema-registry/README.md)
> - [src/05-schema-evolution/README.md](../../../../src/05-schema-evolution/README.md)

## What this demo is about

Demos 1 and 2 agreed on the wire shape by convention — producer and consumer happened to use compatible types. That doesn't scale past one team or one deployment.

This demo puts **Confluent Schema Registry** between the two, uses **Avro** as the format, and walks the `customer-upgraded` topic through three concrete schema versions so the audience can *see* backward- and forward-compatibility in action:

- **v1 → v2** under `BACKWARD` compatibility: consumer upgrades first; a v2 consumer keeps reading v1 messages by filling in the new field's default.
- **v2 → v3** under `FORWARD` compatibility: producer upgrades first; a v2 consumer keeps reading v3 messages by skipping the added field via Avro schema resolution.

**Aspire stack:** Kafka + Kafka UI + Schema Registry + six AddCSharpApp variants (producer-v1/2/3, consumer-v1/2/3). Every app is registered with `.WithExplicitStart()` — start/stop each from the Aspire dashboard to drive the narrative.

## Patterns demonstrated

- **Schema Registry as infrastructure**, wired into the AppHost as a Confluent `cp-schema-registry` container, reachable inside the Aspire network at `http://schema-registry:8081` and on the host at the endpoint Aspire injects as `SchemaRegistry__Url`.
- **Avro `SpecificRecord` serialization** via `Confluent.SchemaRegistry.Serdes.Avro` — `AvroSerializer<T>` / `AvroDeserializer<T>` with a `CachedSchemaRegistryClient`.
- **Confluent 5-byte wire format** (magic byte + schema ID) in every message; consumers fetch the writer's schema by ID and resolve it against their own reader schema.
- **Subject-per-topic (`TopicNameStrategy`)** — subject name is `customer-upgraded-value`.
- **`AutoRegisterSchemas = false`** — schemas are registered explicitly from the Aspire dashboard (commands `01/03/06`), not auto-registered at runtime by the client.
- **Compatibility mode switching** at demo time — dashboard command `04` flips the subject to `FORWARD` between the two evolution hops; `07` resets to `BACKWARD`.
- **Pre-registration compatibility check** — dashboard commands `02/05` POST to `/compatibility/subjects/.../versions/latest` and fail visibly on an incompatible change.
- **Serializer caching** — `CachedSchemaRegistryClient` keeps schema-id lookups off the hot path.

## Anti-patterns / pitfalls (called out in the demo)

- **`AutoRegisterSchemas = true` in production.** Convenient for local dev; in prod it lets any service silently register a schema that breaks a downstream consumer. Keep it `false` in staging/prod and drive registration from CI.
- **Hand-editing the generated Avro class.** The next regen wipes your edits. Wrap the generated type if you need custom behavior; don't mutate it.
- **Changing compatibility mode to `NONE` to unblock a deploy.** That's the fire alarm, not the fire exit. If you need a breaking change, version the topic (`customer-upgraded-v2`) and run both until consumers migrate.
- **Treating `BACKWARD`-compatible as replayable.** `BACKWARD` says new consumers can read old data; it does **not** say old consumers can read new data. Long-retention topics with lagging consumers need `FORWARD` or `FULL`.
- **Hot-deploying a schema change that only the registry knows about.** If your application code still has the old shape, the serializer rejects the new field on the way in. Registry and code evolve together.
- **Mixing formats on one topic.** Each message carries a schema ID, but no .NET deserializer dispatches across formats. Pick one format per topic.

## Evolution story

Subject: `customer-upgraded-value`.

```
v1 (baseline)            v2 (BACKWARD from v1)                 v3 (FORWARD from v2)
-----------------------  ------------------------------------  ----------------------------------------
CustomerId : string      CustomerId : string                   CustomerId : string
UpgradedAt : long        UpgradedAt : long                     UpgradedAt : long
Tier       : string      Tier       : string                   Tier       : string
                         Region     : string = "Unknown"       Region        : string = "Unknown"
                                                               LoyaltyPoints : long   = 0
```

- **v2 is BACKWARD-compatible with v1**: field added with a default. Consumers that upgrade first still decode v1 messages — the default fills in `Region`.
- **v3 is FORWARD-compatible with v2**: field added with a default. Producers that upgrade first emit v3 messages; v2 consumers decode them via Avro schema resolution (writer schema fetched from the registry, reader schema is v2, extra field dropped).

Record name + namespace (`Contracts.CustomerUpgraded`) stay the same — that's the registry's notion of "same schema evolving".

## Demo flow

The full click-by-click runbook lives in **[DEMO-FLOW.md](./DEMO-FLOW.md)** — every step is a numbered `WithCommand` on the `schema-registry` resource (`01 · …` through `07 · …`, plus `99 · List subjects`).

In one breath: `aspire run` → click `01` → start `producer-v1` + `consumer-v1` → click `02` → click `03` → swap to v2 consumer, then v2 producer → click `04` → click `05` → click `06` → swap to v3 producer, then v3 consumer → click `07`.

Inspect the topic in Kafka UI: every message carries a schema ID in the 5-byte prefix, and the UI resolves to the right version via the registry.

## Files in this demo

- `AppHost.cs` — Aspire orchestration (Kafka + Kafka UI + Schema Registry + six variant apps with `WithExplicitStart`) **and** the eight numbered `WithCommand` entries that drive the demo from the dashboard.
- `DEMO-FLOW.md` — click-by-click runbook for the dashboard.
- `ProducerV1/V2/V3.cs`, `ConsumerV1/V2/V3.cs` — file-based apps, one per schema version. The Avro-generated `Contracts.CustomerUpgraded` class is inlined at the bottom of each file — file-based programs are single-compilation-unit, so there is no cross-variant collision.
- `schemas/customer-upgraded-v{1,2,3}.avsc` — source of truth for every registered schema.
- `generated/CustomerUpgradedV{1,2,3}.cs` — reference copy of the `avrogen` output, kept in-tree for diff visibility. The runtime uses the inlined copy; regen via `scripts/generate-avro-classes.sh` and then paste the new body into the variant files.
- `scripts/generate-avro-classes.sh` — installs `Apache.Avro.Tools` as a global `dotnet` tool and runs `avrogen` for each schema. Build-time only; not a dashboard command.

## References

- Talk: [dry-run/STORY.md §9 — Schema Registry + Evolution](../../STORY.md)
- Canonical: [src/04-schema-registry/README.md](../../../../src/04-schema-registry/README.md), [src/05-schema-evolution/README.md](../../../../src/05-schema-evolution/README.md)
- [Confluent Schema Registry — Overview](https://docs.confluent.io/platform/current/schema-registry/index.html)
- [Confluent Schema Registry — REST API reference](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [Confluent — Schema Evolution and Compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Apache Avro — Specification (schema resolution, defaults)](https://avro.apache.org/docs/current/specification/)
- [`Confluent.SchemaRegistry.Serdes.Avro` on NuGet](https://www.nuget.org/packages/Confluent.SchemaRegistry.Serdes.Avro)
- [`Apache.Avro.Tools` on NuGet (`dotnet avrogen`)](https://www.nuget.org/packages/Apache.Avro.Tools)
- [Laila Bougria — The Ugly Truth About Event-Driven](https://www.youtube.com/watch?v=6TCbJtPnits)
- [Martin Fowler — Evolving Publisher Partner Integration](https://martinfowler.com/articles/evolving-publisher-partner-integration.html)
