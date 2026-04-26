# Demo 7 — Testing Kafka in .NET

> Story reference: [dry-run/STORY.md §14](../../STORY.md)
> Canonical spec: [src/12-testing/README.md](../../../../src/12-testing/README.md)

Placeholder folder for the post-dry-run cut. See the canonical spec above.

**Key hook for the audience:** the "consumer read from end vs. beginning" misconfiguration story — only caught by integration tests, not by unit tests of the handler. Use it to justify the two-layer strategy.

**Layers:**
- **Unit:** handler as a plain class, no Kafka
- **Integration:** Testcontainers with Redpanda — real broker, real schema registry
