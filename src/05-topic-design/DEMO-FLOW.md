# Demo 4 — Click-by-Click Runbook

> Total demo time: ~5 minutes if you talk over the producer/consumer logs as they scroll.

## Pre-flight

```bash
cd src/05-topic-design
aspire run
```

The dashboard appears at `https://localhost:171xx/login?...`. Wait for **broker**, **schema-registry**, and **kafka-ui** to all reach *Running*. Every C# app shows *Disabled (explicit start)* — that's intentional.

You'll click between three resources during the demo:

| Resource | What you do with it |
|---|---|
| `schema-registry` | runs the two custom commands (`01 · List subjects`, `99 · Delete all subjects`) |
| `producer-<strategy>` / `consumer-<strategy>` | start and stop one pair at a time to demonstrate that strategy |
| `kafka-ui` | (optional) open in a browser to inspect topics + the registry's view of subjects |

## Act 1 — TopicNameStrategy *(default; one type per topic)*

1. Click **`schema-registry → 01 · List subjects`**. Result panel shows `[]` — empty registry, clean slate.
2. **Start** `producer-topic-name`. Watch its log:
   ```
   -> orders-tn[0]@0    Order     total=19.99
   -> customers-tn[0]@0 Customer  email=cust1@example.com
   -> orders-tn[0]@1    Order     total=21.99
   ```
   Two topics, alternating types — same wire-up as Demo 3 but using both `Order` and `Customer`.
3. **Start** `consumer-topic-name`. Its log echoes both shapes:
   ```
   <- orders-tn[0]@0    schema=Contracts.Order     key=cust-00000
   <- customers-tn[0]@0 schema=Contracts.Customer  key=cust-00001
   ```
   The consumer uses `GenericRecord` so it can deserialize whatever schema each topic carries.
4. Click **`01 · List subjects`** again. Now:
   ```json
   ["customers-tn-value", "orders-tn-value"]
   ```
   *Two subjects, one per topic. The record type isn't anywhere in the subject name.* Read this aloud — it's the punchline of Act 1.
5. **Stop** `producer-topic-name` and `consumer-topic-name`.
6. Click **`schema-registry → 99 · Delete all subjects`**. Soft-deletes then permanent-deletes every subject so the next act starts fresh.
7. (sanity) Click `01 · List subjects` → `[]`.

## Act 2 — RecordNameStrategy *(multi-type topics, one schema per record cluster-wide)*

1. **Start** `producer-record-name`. One topic now (`commerce-events-rn`), but **two record types** alternating:
   ```
   -> commerce-events-rn[0]@0  Order      total=39.98
   -> commerce-events-rn[0]@1  OrderItem  sku=SKU-0001 qty=2
   -> commerce-events-rn[0]@2  Order      total=39.98
   -> commerce-events-rn[0]@3  OrderItem  sku=SKU-0003 qty=1
   ```
2. **Start** `consumer-record-name`. The consumer dispatches per `Schema.Fullname` — same Avro deserializer, two output shapes:
   ```
   <- commerce-events-rn[0]@0  schema=Contracts.Order      key=ord-00000  total=39.98
   <- commerce-events-rn[0]@1  schema=Contracts.OrderItem  key=ord-00000  sku=SKU-0001 qty=2
   ```
3. Click **`01 · List subjects`**:
   ```json
   ["Contracts.Order", "Contracts.OrderItem"]
   ```
   *The topic name is gone. Each record's Avro fullname is the subject. If you produced `Contracts.Order` to **any** other topic on this cluster, it would reuse the same subject and the same schema.* That's the global coupling you trade off for being allowed to mix types on one topic.
4. **Stop** the pair.
5. **`99 · Delete all subjects`**, then **`01 · List subjects`** to confirm `[]`.

## Act 3 — TopicRecordNameStrategy *(multi-type, per-topic schema scope)*

1. **Start** `producer-topic-record-name`. Producer alternates between **two** topics, both carrying `Order`:
   ```
   -> purchases-trn[0]@0     Order  total=49.99
   -> interactions-trn[0]@0  Order  total=50.99
   -> purchases-trn[0]@1     Order  total=51.99
   -> interactions-trn[0]@1  Order  total=52.99
   ```
2. **Start** `consumer-topic-record-name`. Both topics, same schema fullname on every message:
   ```
   <- purchases-trn[0]@0     schema=Contracts.Order  key=cust-00000
   <- interactions-trn[0]@0  schema=Contracts.Order  key=cust-00001
   ```
3. Click **`01 · List subjects`**:
   ```json
   ["interactions-trn-Contracts.Order", "purchases-trn-Contracts.Order"]
   ```
   *Same record type, two topics, **two distinct subjects**. This is the strategy that lets the legacy `purchases` topic and the new `interactions` topic each evolve `Contracts.Order` independently — neither one is constrained by the other's compatibility history.*
4. **Stop** the pair.

## Wrap

Click `01 · List subjects` after each act to *anchor* the punchline visually — the audience sees the registry's view change shape per strategy without you ever editing a topic name or a record namespace.

If you have time for a fourth beat, switch to `kafka-ui` and walk the **Schema Registry** tab — Kafka UI shows the same subject list with their schemas, which makes the contrast tangible to anyone who hasn't seen Schema Registry's REST API before.

## Resetting between full runs

`99 · Delete all subjects` does soft + permanent delete on every subject, so the registry is clean for the next run. Topics on Kafka itself stick around (Confluent's `cp-schema-registry` doesn't manage topics) — that's fine, they get reused.

If you also want to wipe topics: `aspire stop`, then `docker volume prune` against the broker's data volume, then `aspire run` again.

## Why `AutoRegisterSchemas = true` in this demo

Every serializer here uses `AutoRegisterSchemas = true` because the demo's whole point is *watching subjects appear* as you produce. In production you'd flip this to `false` and register schemas from CI — same stance as Demo 3, see [`../04-schema-registry-evolution/README.md`](../04-schema-registry-evolution/README.md). Particularly under `RecordNameStrategy`, an auto-register typo silently creates a new global subject, which is bad in a way that's hard to notice.
