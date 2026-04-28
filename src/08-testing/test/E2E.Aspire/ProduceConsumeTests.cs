using Confluent.Kafka;

namespace E2E.Aspire;

[Collection(nameof(AspireStackCollection))]
public sealed class ProduceConsumeTests(AspireStackFixture stack)
{
    private const string Topic = "customer-upgraded";
    private const string GroupId = "customer-upgraded-consumer";
    private const int PartitionCount = 3;
    private const int MessageCount = 100;

    [Fact]
    public async Task The_consumer_consumes_every_message_the_producer_publishes()
    {
        // The producer is configured with Producer__MaxMessages=100 (see fixture); it self-exits when done.
        // The consumer runs forever inside the Aspire graph. We wait for the consumer group's committed
        // offsets on customer-upgraded to sum to 100.
        await ConsumerOffsetWaiter.WaitForCommittedAsync(
            stack.BootstrapServers, GroupId, Topic, MessageCount,
            TimeSpan.FromMinutes(2), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task The_topic_is_created_with_three_partitions()
    {
        // Wait for the producer to finish — by then the topic has been created via KafkaFlow's
        // CreateTopicIfNotExists(numberOfPartitions: 3).
        await stack.ResourceNotifications.WaitForResourceAsync(
            "producer", KnownResourceStates.Finished, TestContext.Current.CancellationToken);

        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = stack.BootstrapServers }).Build();
        var meta = admin.GetMetadata(Topic, TimeSpan.FromSeconds(10));
        var topic = Assert.Single(meta.Topics);
        Assert.Equal(Topic, topic.Topic);
        Assert.Equal(PartitionCount, topic.Partitions.Count);
    }
}
