using System.ComponentModel.DataAnnotations;
using KafkaFlow;

namespace Consumer.Configs;

/// <summary>
/// Consumer-side knobs: which topic to subscribe to, group id, KafkaFlow worker pool sizing,
/// and the partition layout used when the consumer creates the topic.
/// Bound from the <c>Consumer</c> section of <c>appsettings.json</c>.
/// </summary>
public sealed class ConsumerOptions
{
    /// <summary>Source topic.</summary>
    [Required]
    public string Topic { get; set; } = "customer-upgraded";

    /// <summary>Consumer group id.</summary>
    [Required]
    public string GroupId { get; set; } = "customer-upgraded-consumer";

    /// <summary>Number of partitions to use when this side creates the topic.</summary>
    [Range(1, 100)]
    public int NumPartitions { get; set; } = 3;

    /// <summary>Replication factor for topic auto-creation.</summary>
    [Range(1, 10)]
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>
    /// When <c>true</c> (the default) the consumer asks KafkaFlow to <c>CreateTopicIfNotExists</c>
    /// at bus startup. Set to <c>false</c> when the topic is provisioned externally — typical for
    /// integration tests (which pre-create) and for production where topic management is owned
    /// by infra automation, not the application.
    /// </summary>
    public bool CreateTopicOnStart { get; set; } = true;

    /// <summary>KafkaFlow internal buffer size per consumer instance.</summary>
    [Range(1, 10_000)]
    public int BufferSize { get; set; } = 100;

    /// <summary>Number of worker threads processing buffered messages.</summary>
    [Range(1, 64)]
    public int WorkersCount { get; set; } = 1;

    /// <summary>Where to start reading when the group has no committed offset.</summary>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;
}
