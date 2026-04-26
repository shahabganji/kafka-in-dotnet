using Contracts;

namespace Producer;

/// <summary>
/// Builds <see cref="CustomerUpgraded"/> events for a given customer counter.
/// Pure logic — extracted so it can be unit-tested without Kafka.
/// </summary>
public interface ICustomerUpgradedFactory
{
    /// <summary>Builds an event for the n-th customer in this run.</summary>
    CustomerUpgraded Create(int counter);
}

/// <summary>Default factory: deterministic tier rotation, optional source rotation, current UTC timestamp.</summary>
public sealed class CustomerUpgradedFactory(TimeProvider? timeProvider = null) : ICustomerUpgradedFactory
{
    internal static readonly string[] Tiers = ["bronze", "silver", "gold", "platinum"];
    internal static readonly string?[] Sources = ["web", "mobile", "in-store", null, "partner"];

    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <inheritdoc />
    public CustomerUpgraded Create(int counter)
    {
        if (counter < 0)
            throw new ArgumentOutOfRangeException(nameof(counter), counter, "Counter must be non-negative.");

        return new CustomerUpgraded
        {
            CustomerId = $"cust-{counter:D5}",
            UpgradedAt = _time.GetUtcNow().ToUnixTimeMilliseconds(),
            Tier = Tiers[counter % Tiers.Length],
            Source = Sources[counter % Sources.Length],
        };
    }
}
