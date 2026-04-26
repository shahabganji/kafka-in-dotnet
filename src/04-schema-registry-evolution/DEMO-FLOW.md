# Demo flow — schema-registry-evolution (dashboard edition)

Click-by-click order to drive the demo from the **Aspire dashboard** instead of the shell scripts under `scripts/`.

Every step that says *click `NN · …`* runs a custom command on the **`schema-registry`** resource. The numeric prefix is just to keep them in walking order in the dashboard's command list.

Each consumer has its own consumer group (`customer-upgraded-consumer-v{1,2,3}`), so swapping consumers always replays from offset 0 — that makes the schema-resolution behaviour visible across **all** prior writes, not just the new ones.

---

## 0 · Setup

1. From this directory: `aspire run`
2. Wait for `broker` and `schema-registry` to go green
3. *(optional)* Click **`99 · List subjects`** on `schema-registry` → expect `[]` in the command output

> Default subject-level compatibility on the registry is `BACKWARD`. We'll only flip it once, in Phase 3.

---

## Schema evolution at a glance

Subject: `customer-upgraded-value`. Each transition demonstrates **both** allowed operations for that compatibility mode.

```
v1 (baseline)                v2 (BACKWARD from v1)              v3 (FORWARD from v2)
---------------------------  ---------------------------------  ----------------------------------
CustomerId : string          CustomerId : string                CustomerId : string
UpgradedAt : long            UpgradedAt : long                  UpgradedAt : long
Tier       : string          Tier       : string                Tier          : string
Source     : null|string =0  Region     : null|string = null    LoyaltyPoints : long   = 0
                             [Source removed]                   [Region removed]
                             [Region added (optional)]          [LoyaltyPoints added]
```

- **v1 → v2 under `BACKWARD`**: *removes* `Source` (had a default in v1) and *adds optional* `Region`. Consumers upgrade first; v2 readers fill `Region = null` on v1 messages.
- **v2 → v3 under `FORWARD`**: *removes* optional `Region` (had a default in v2) and *adds* `LoyaltyPoints`. Producers upgrade first; v2 readers keep working — they fill `Region = null` on v3 messages and silently skip the unknown `LoyaltyPoints`.

Record name + namespace (`Contracts.CustomerUpgraded`) stay the same — that's the registry's notion of "same schema evolving".

---

## 1 · Phase 1 — baseline (v1)

Goal: stand up clean v1 traffic so the audience sees a working pipeline.

| # | Action                                     | What to expect                                        |
|---|--------------------------------------------|-------------------------------------------------------|
| 1 | Click **`01 · Register schema v1 (baseline)`** | `200 OK`, `{ "id": 1 }`                            |
| 2 | Start `producer-v1` from the dashboard     | logs: `v1 -> ... tier=... source={web\|mobile\|in-store\|(null)\|partner}` |
| 3 | Start `consumer-v1`                        | logs: `v1 <- ... tier=... source=...` (matches the producer) |

Open Kafka UI → topic `customer-upgraded` → message has the **5-byte Confluent prefix** (`0x00` + schema ID `1`). The payload itself does **not** carry the schema — only the registry does.

---

## 1.5 · Phase 1.5 — what BACKWARD forbids (rejection demo)

Goal: before showing the *valid* v2, prove the registry enforces compatibility.

`v2-bad` adds `Region` as a **required** field with no default. Under `BACKWARD`, a v2-bad reader couldn't fill in a value when reading v1 data → registry rejects.

| # | Action                                                                  | What to expect                                                                                                  |
|---|-------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| 1 | Click **`02b · Check v2-bad compatibility (BACKWARD)`**                 | command goes **red**: `INCOMPATIBLE: {"is_compatible":false}`                                                    |
| 2 | Click **`03b · Try to register v2-bad`**                                | command goes **red**: HTTP 409 with `errorType: READER_FIELD_MISSING_DEFAULT_VALUE` and the offending field name |
| 3 | *(optional)* Start `producer-v2-bad` from the dashboard                 | crashes on first `ProduceAsync` with the same 409 — `AutoRegisterSchemas = true` (the anti-pattern) hits the same wall |

**The teaching beat**: clicking the buttons above is exactly what your CI should do **before** a deploy. If 02b/03b fail in CI, the deploy stops; if the only thing checking is `AutoRegisterSchemas = true` at runtime in production, you've already shipped a broken producer.

---

## 2 · Phase 2 — BACKWARD hop (consumer-first)

Goal: show that under `BACKWARD`, v2 (the *valid* one) lets a v2 consumer decode v1 messages by filling the new optional field's default.

> Mode is still `BACKWARD` (default). v2 *removes* `Source` and *adds* optional `Region` (`["null","string"]`, default `null`).

| # | Action                                                | What to expect                                                                                       |
|---|-------------------------------------------------------|------------------------------------------------------------------------------------------------------|
| 1 | Click **`02 · Check v2 compatibility (BACKWARD)`**    | `is_compatible: true`                                                                                |
| 2 | Click **`03 · Register schema v2`**                   | `200 OK`, `{ "id": 2 }`                                                                              |
| 3 | Stop `consumer-v1`, start `consumer-v2`               | reads from earliest in its own group: `Source` is silently dropped; `Region = (null)` (Avro default) |
| 4 | Stop `producer-v1`, start `producer-v2`               | logs: `v2 -> ... tier=... region=...` (real region values, no `Source`)                              |

Watch consumer-v2's tail flip from `region=(null)` (while reading v1 backlog) to `region=EU-WEST/...` (once producer-v2 starts emitting).

This is the **"Consumers first"** row in the compatibility matrix.

---

## 3 · Phase 3 — FORWARD hop (producer-first)

Goal: show that under `FORWARD`, v3 lets a v2 consumer keep decoding v3 messages by filling the removed optional field's default and ignoring the new field.

> v3 *removes* optional `Region` and *adds* `LoyaltyPoints` (`long`, default `0`). We flip the subject to `FORWARD` first.

| # | Action                                                | What to expect                                                                                                                  |
|---|-------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| 1 | Click **`04 · Set compatibility = FORWARD`**          | `200 OK`                                                                                                                        |
| 2 | Click **`05 · Check v3 compatibility (FORWARD)`**     | `is_compatible: true`                                                                                                           |
| 3 | Click **`06 · Register schema v3`**                   | `200 OK`, `{ "id": 3 }`                                                                                                         |
| 4 | Stop `producer-v2`, start `producer-v3`               | logs: `v3 -> ... tier=... points=...` (no region). `consumer-v2` keeps decoding: drops `LoyaltyPoints`, fills `region=(null)`. |
| 5 | Stop `consumer-v2`, start `consumer-v3`               | reads from earliest in its own group: `points` visible on every message (default `0` for older v1/v2 writes; real values for v3) |

This is the **"Producers first"** row in the compatibility matrix.

---

## 4 · Phase 4 — reset for a clean re-run

| # | Action                                                | What to expect           |
|---|-------------------------------------------------------|--------------------------|
| 1 | Click **`07 · Reset compatibility = BACKWARD`**       | `200 OK`                 |
| 2 | *(optional)* `aspire stop` then `aspire run`          | fresh broker + registry  |

---

## Why BACKWARD vs FORWARD vs FULL — the matrix from the slide

| Mode      | Who upgrades first | Allowed (both kinds in this demo)                                                  | Pick it when                                                                            |
|-----------|--------------------|------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------|
| BACKWARD  | Consumers first    | **Add optional fields** (with default) **+ remove fields**                          | Consumers can use the next version of the schema to process messages from the previous |
| FORWARD   | Producers first    | **Remove optional fields** (had defaults) **+ add fields**                          | Consumers can use the previous version while processing messages from the new version  |
| FULL      | Either order       | Intersection of BACKWARD + FORWARD — only "add optional" and "remove optional"     | When you need both directions                                                            |

**What's *not* allowed** (this is what `02b`/`03b` show):
- Under BACKWARD: adding a required field with no default — new reader can't fill it from old data.
- Under FORWARD: removing a required field with no default — old reader has no default to substitute when the field disappears.

---

## Build-time step (not in the dashboard)

Schema generation via `avrogen` is intentionally **not** a dashboard command — it's a build-time step. Run `scripts/generate-avro-classes.sh` and paste the body into `ProducerVN.cs` / `ConsumerVN.cs`.

## Bypassing the dashboard

If you ever need to reproduce a command from the shell, all of them are thin wrappers over the Schema Registry HTTP API at `http://localhost:8081`:

```bash
curl -s http://localhost:8081/subjects                                 # = 99
curl -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
     -d '{"compatibility":"FORWARD"}' \
     http://localhost:8081/config/customer-upgraded-value              # = 04
```

Register / check / list the same way — see `AppHost.cs` for the exact payloads.
