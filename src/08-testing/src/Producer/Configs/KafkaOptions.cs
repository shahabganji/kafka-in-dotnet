using System.ComponentModel.DataAnnotations;

namespace Producer.Configs;

/// <summary>
/// Cluster-level Kafka configuration shared by every producer/consumer in this project.
/// Bound from the <c>Kafka</c> section of <c>appsettings.json</c>; values can be overridden
/// by environment variables (e.g. <c>Kafka__BootstrapServers</c>) or — in Aspire-hosted runs —
/// bridged from <c>ConnectionStrings:broker</c> and <c>SchemaRegistry:Url</c>.
/// </summary>
public sealed class KafkaOptions
{
    internal const string Section = "Kafka";
    
    /// <summary>Comma-separated list of broker endpoints (e.g. <c>localhost:9092</c>).</summary>
    [Required]
    public string BootstrapServers { get; set; } = string.Empty;

    /// <summary>Confluent-compatible Schema Registry URL.</summary>
    [Required, Url]
    public string SchemaRegistryUrl { get; set; } = string.Empty;
}
