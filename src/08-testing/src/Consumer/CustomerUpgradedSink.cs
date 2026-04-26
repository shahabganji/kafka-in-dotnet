using Contracts;

namespace Consumer;

/// <summary>
/// Side-effect seam for the consumer. The handler delegates here so unit tests can
/// observe what the handler decides without spinning up Kafka.
/// </summary>
public interface ICustomerUpgradedSink
{
    /// <summary>Records that an event was processed.</summary>
    ValueTask AcceptAsync(CustomerUpgraded message, CancellationToken cancellationToken);
}

/// <summary>In-memory sink — collects everything the consumer hands it. Useful for tests and demos.</summary>
public sealed class InMemoryCustomerUpgradedSink : ICustomerUpgradedSink
{
    private readonly List<CustomerUpgraded> _events = [];
    private readonly Lock _gate = new();

    public IReadOnlyList<CustomerUpgraded> Received
    {
        get { lock (_gate) return [.. _events]; }
    }

    /// <inheritdoc />
    public ValueTask AcceptAsync(CustomerUpgraded message, CancellationToken cancellationToken)
    {
        lock (_gate) _events.Add(message);
        return ValueTask.CompletedTask;
    }
}
