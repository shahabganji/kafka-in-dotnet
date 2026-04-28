using Confluent.Kafka;

namespace E2E.Testcontainers;

[Collection(nameof(KafkaStackCollection))]
public sealed class ProduceConsumeTests(KafkaStackFixture stack)
{
    private const string Topic = "customer-upgraded";
    private const string GroupId = "customer-upgraded-consumer";
    private const int PartitionCount = 3;
    private const int MessageCount = 100;

    [Fact]
    public async Task The_consumer_consumes_every_message_the_producer_publishes()
    {
        await using var consumer = AppRunner.StartConsumer(stack.BootstrapServers, stack.SchemaRegistryUrl);
        await using var producer = AppRunner.StartProducer(stack.BootstrapServers, stack.SchemaRegistryUrl, maxMessages: MessageCount, intervalMs: 0);

        var producerExit = await producer.WaitForExitAsync(TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken);
        Assert.Equal(0, producerExit);

        await ConsumerOffsetWaiter.WaitForCommittedAsync(
            stack.BootstrapServers, GroupId, Topic, MessageCount,
            TimeSpan.FromMinutes(1), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task The_topic_is_created_with_three_partitions()
    {
        await using var producer = AppRunner.StartProducer(stack.BootstrapServers, stack.SchemaRegistryUrl, maxMessages: 1, intervalMs: 0);
        var exit = await producer.WaitForExitAsync(TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken);
        Assert.Equal(0, exit);

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = stack.BootstrapServers }).Build();
        var meta = admin.GetMetadata(Topic, TimeSpan.FromSeconds(10));
        var topic = Assert.Single(meta.Topics);
        Assert.Equal(Topic, topic.Topic);
        Assert.Equal(PartitionCount, topic.Partitions.Count);
    }
}
