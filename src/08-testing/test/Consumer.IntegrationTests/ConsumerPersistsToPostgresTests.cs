namespace Consumer.IntegrationTests;

/// <summary>
/// Boots the consumer in-process via <see cref="WebApplicationFactory{TEntryPoint}"/>,
/// pointed at a Testcontainers-managed Redpanda + Postgres stack. The test takes the
/// <em>producer</em> side: it publishes a controlled set of <see cref="CustomerUpgraded"/>
/// Avro messages to a unique <c>customer-upgraded-test-{guid}</c> topic, then asserts they
/// land as rows in the consumer's Postgres table — the actual side effect a real consumer
/// would have.
/// </summary>
public sealed class ConsumerPersistsToPostgresTests(StackFixture stack)
    : IClassFixture<StackFixture>
{
    [Fact]
    public async Task consumer_persists_received_avro_messages_to_postgres()
    {
        await using var consumer = stack.StartConsumer();

        // Three controlled messages, deliberately exercising:
        //  1. all fields populated
        //  2. nullable Source = null
        //  3. nullable Age = null
        var messages = new[]
        {
            new CustomerUpgraded
            {
                CustomerId = "cust-int-001",
                UpgradedAt = DateTime.UtcNow,
                Tier = "gold",
                Source = "web",
                Age = 30,
            },
            new CustomerUpgraded
            {
                CustomerId = "cust-int-002",
                UpgradedAt = DateTime.UtcNow,
                Tier = "silver",
                Source = null,
                Age = 45,
            },
            new CustomerUpgraded
            {
                CustomerId = "cust-int-003",
                UpgradedAt = DateTime.UtcNow,
                Tier = "platinum",
                Source = "mobile",
                Age = null,
            },
        };

        await PublishAsync(consumer.Topic, messages);

        // Wait for the consumer's PostgresCustomerUpgradedSink to upsert all three rows.
        var ids = messages.Select(m => m.CustomerId).ToArray();
        var rows = await WaitForRowsAsync(stack.Database.ConnectionString, ids,
            expected: messages.Length, timeout: TimeSpan.FromSeconds(30));

        Assert.Equal(messages.Length, rows.Count);

        var byId = rows.ToDictionary(r => r.customer_id);

        Assert.Equal("gold",     byId["cust-int-001"].tier);
        Assert.Equal("web",      byId["cust-int-001"].source);
        Assert.Equal(30,         byId["cust-int-001"].age);

        Assert.Equal("silver",   byId["cust-int-002"].tier);
        Assert.Null(byId["cust-int-002"].source);
        Assert.Equal(45,         byId["cust-int-002"].age);

        Assert.Equal("platinum", byId["cust-int-003"].tier);
        Assert.Equal("mobile",   byId["cust-int-003"].source);
        Assert.Null(byId["cust-int-003"].age);
    }

    /// <summary>
    /// Builds a Confluent.Kafka producer with the same Avro wire format the real producer uses,
    /// publishes <paramref name="messages"/> to <paramref name="topic"/>, and flushes before
    /// returning. Mirrors the production producer's setup so the consumer sees byte-identical
    /// envelopes (schema id + Avro payload).
    /// </summary>
    private async Task PublishAsync(string topic, IReadOnlyList<CustomerUpgraded> messages)
    {
        using var registry = new CachedSchemaRegistryClient(
            new SchemaRegistryConfig { Url = stack.Broker.SchemaRegistryUrl });

        using var producer = new ProducerBuilder<string, CustomerUpgraded>(new ProducerConfig
            {
                BootstrapServers = stack.Broker.BootstrapServers,
                Acks = Acks.All,
                EnableIdempotence = true,
            })
            .SetKeySerializer(Serializers.Utf8)
            .SetValueSerializer(new AvroSerializer<CustomerUpgraded>(
                registry,
                new AvroSerializerConfig { AutoRegisterSchemas = true }))
            .Build();

        foreach (var msg in messages)
        {
            await producer.ProduceAsync(topic,
                new Message<string, CustomerUpgraded> { Key = msg.CustomerId, Value = msg });
        }

        producer.Flush(TimeSpan.FromSeconds(5));
    }

    private static async Task<List<CustomerUpgradeRow>> WaitForRowsAsync(
        string connectionString, string[] customerIds, int expected, TimeSpan timeout)
    {
        const string Sql =
            """
            SELECT customer_id, tier, source, age, upgraded_at
            FROM customer_upgrades
            WHERE customer_id = ANY(@ids)
            """;

        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();

        var deadline = DateTime.UtcNow + timeout;
        List<CustomerUpgradeRow> rows = [];

        while (DateTime.UtcNow < deadline)
        {
            rows = (await conn.QueryAsync<CustomerUpgradeRow>(Sql, new { ids = customerIds })).ToList();
            if (rows.Count >= expected) break;
            await Task.Delay(200);
        }

        return rows;
    }

    // ReSharper disable InconsistentNaming -- snake_case matches the SQL column names directly.
    private sealed record CustomerUpgradeRow(
        string customer_id,
        string tier,
        string? source,
        int? age,
        DateTime upgraded_at);
}
