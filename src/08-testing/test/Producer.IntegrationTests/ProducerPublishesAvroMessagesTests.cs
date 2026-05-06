namespace Producer.IntegrationTests;

/// <summary>
/// Boots the producer in-process via <see cref="WebApplicationFactory{TEntryPoint}"/>,
/// pointed at a Testcontainers-managed Redpanda (Kafka API + Schema Registry), and
/// verifies that an external Confluent.Kafka consumer reads back the Avro messages
/// the worker produced. Topic name is unique per test so it cannot collide with the
/// production-shape configuration in <c>appsettings.json</c>.
/// </summary>
public sealed class ProducerPublishesAvroMessagesTests(BrokerFixture broker)
    : IClassFixture<BrokerFixture>
{
    [Fact]
    public async Task producer_publishes_avro_customer_upgraded_messages_to_topic()
    {
        await using var producer = broker.StartProducer();

        // External consumer that reads from the same topic via the Schema Registry.
        using var registry = new CachedSchemaRegistryClient(
            new SchemaRegistryConfig { Url = broker.Config.SchemaRegistryUrl });

        using var consumer = new ConsumerBuilder<string, CustomerUpgraded>(new ConsumerConfig
            {
                BootstrapServers = broker.Config.BootstrapServers,
                GroupId = $"integration-test-{Guid.NewGuid():N}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
            })
            .SetKeyDeserializer(Deserializers.Utf8)
            .SetValueDeserializer(new AvroDeserializer<CustomerUpgraded>(registry).AsSyncOverAsync())
            .Build();

        consumer.Subscribe(producer.Topic);

        var received = await ConsumeUntilAsync(consumer, count: 3, timeout: TimeSpan.FromSeconds(30));

        Assert.Equal(3, received.Count);
        Assert.All(received, evt =>
        {
            Assert.False(string.IsNullOrWhiteSpace(evt.CustomerId));
            Assert.Contains(evt.Tier, new[] { "bronze", "silver", "gold", "platinum" });
            Assert.True(evt.UpgradedAt > DateTime.UnixEpoch);
        });

        consumer.Close();
    }

    private static async Task<List<CustomerUpgraded>> ConsumeUntilAsync(
        IConsumer<string, CustomerUpgraded> consumer,
        int count,
        TimeSpan timeout)
    {
        var received = new List<CustomerUpgraded>(count);
        var deadline = DateTime.UtcNow + timeout;

        while (received.Count < count && DateTime.UtcNow < deadline)
        {
            var result = consumer.Consume(TimeSpan.FromSeconds(1));
            if (result?.Message?.Value is { } evt) received.Add(evt);
            await Task.Yield();
        }

        return received;
    }
}
