using Confluent.Kafka;

namespace E2E.Aspire;

/// <summary>
/// Polls the Kafka cluster via <see cref="IAdminClient"/> until the committed offsets for
/// <paramref name="groupId"/> on <paramref name="topic"/> sum to <paramref name="expected"/>.
/// E2E tests use this to verify the actual consumer process consumed every produced message.
/// </summary>
internal static class ConsumerOffsetWaiter
{
    public static async Task WaitForCommittedAsync(
        string bootstrap,
        string groupId,
        string topic,
        long expected,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = bootstrap }).Build();

        var deadline = DateTime.UtcNow + timeout;
        long lastSeen = 0;
        while (DateTime.UtcNow < deadline)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var partitions = ListPartitions(admin, topic);
            if (partitions.Count > 0)
            {
                var topicPartitions = new ConsumerGroupTopicPartitions(
                    groupId,
                    [.. partitions.Select(p => new TopicPartition(topic, p))]);

                try
                {
                    var result = await admin.ListConsumerGroupOffsetsAsync([topicPartitions]);
                    long sum = 0;
                    foreach (var entry in result)
                    foreach (var partition in entry.Partitions)
                        if (partition.Offset.Value >= 0) sum += partition.Offset.Value;

                    lastSeen = sum;
                    if (sum >= expected) return;
                }
                catch (KafkaException)
                {
                    // group may not exist yet — keep polling
                }
            }

            await Task.Delay(250, cancellationToken);
        }

        throw new TimeoutException(
            $"Consumer group '{groupId}' did not reach {expected} committed offsets on '{topic}' within {timeout}. Last observed: {lastSeen}.");
    }

    private static IReadOnlyList<int> ListPartitions(IAdminClient admin, string topic)
    {
        try
        {
            var meta = admin.GetMetadata(topic, TimeSpan.FromSeconds(10));
            var topicMeta = meta.Topics.FirstOrDefault(t => t.Topic == topic);
            return topicMeta is null ? [] : [.. topicMeta.Partitions.Select(p => p.PartitionId)];
        }
        catch (KafkaException)
        {
            return [];
        }
    }
}
