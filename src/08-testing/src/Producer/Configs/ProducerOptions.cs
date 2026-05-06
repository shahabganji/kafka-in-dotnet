using System.ComponentModel.DataAnnotations;

namespace Producer.Configs;

/// <summary>
/// Producer-side knobs for the <c>customer-upgraded</c> demo: which topic to publish to,
/// how it should be created if missing, and the cadence/length of the synthetic event stream.
/// Bound from the <c>Producer</c> section of <c>appsettings.json</c>.
/// </summary>
public sealed class ProducerOptions
{
    internal const string Section = "Producer";
    
    /// <summary>Destination topic.</summary>
    [Required]
    public string Topic { get; set; } = "customer-upgraded";

    /// <summary>Number of partitions to use when the producer creates the topic.</summary>
    [Range(1, 100)]
    public int NumPartitions { get; set; } = 3;

    /// <summary>Replication factor for topic auto-creation. Demo broker is single-node, so default 1.</summary>
    [Range(1, 10)]
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>Delay between two messages, in milliseconds.</summary>
    [Range(50, 60_000)]
    public int IntervalMs { get; set; } = 1000;

    /// <summary>Stop after producing this many messages. <c>null</c> = run until cancelled.</summary>
    public int? MaxMessages { get; set; }
}
