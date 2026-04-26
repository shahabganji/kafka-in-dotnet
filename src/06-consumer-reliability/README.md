# Demo 5 — Consumer Reliability: Non-Happy-Path

> Story reference: [dry-run/STORY.md §11](../../STORY.md)
> Canonical spec: [src/07-consumer-reliability/README.md](../../../../src/07-consumer-reliability/README.md)

Placeholder folder for the post-dry-run cut. **This is the reshaped demo** — it explicitly shows failure paths, not just happy produce/consume.

**Two live failure paths to demonstrate:**

1. **Poison-pill → Dead-Letter Topic**
   - Produce a malformed message into `customer-upgraded`
   - `Consume()` throws `ConsumeException` (typed deserializer catches it)
   - Message routed to `customer-upgraded.dlt`
   - Point out: deserialization errors happen **before** your handler runs — catch them separately

2. **Transient error → retry with backoff + jitter**
   - Simulate a downstream 503 from the handler
   - Configure retries with exponential backoff + jitter
   - Retry succeeds on attempt 3; message ACK'd and committed

**On-slide error taxonomy** (make "failures are not equal" concrete):

| Type | Example | Strategy |
|---|---|---|
| Transient | DB timeout, network blip | Retry w/ exp backoff + jitter |
| Poison | Malformed payload, deserialization | Route to DLT — never retry |
| Infrastructure | Broker down, kicked from group | Log, alert, back off — not per-message |

**Out of scope for the demo** (narrative only in the slide): idempotent consumer / inbox pattern. Keep the demo tight.

**Origin of this reshaping:** Gabriel during dry-run — "just showing the successful thingy is too lame. Failures are not equal; you need different strategies for different things."
