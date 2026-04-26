using Contracts;
using KafkaFlow;
using Microsoft.Extensions.Logging;

namespace Consumer;

/// <summary>
/// KafkaFlow handler for <see cref="CustomerUpgraded"/>. Validates the payload then forwards
/// to the configured <see cref="ICustomerUpgradedSink"/>. Pure logic lives in <see cref="HandleAsync"/>
/// so it can be unit-tested without a Kafka context.
/// </summary>
public sealed class CustomerUpgradedHandler(
    ICustomerUpgradedSink sink,
    ILogger<CustomerUpgradedHandler> log) : IMessageHandler<CustomerUpgraded>
{
    /// <summary>Topic this handler is wired to.</summary>
    public const string Topic = "customer-upgraded";

    /// <summary>Consumer group id.</summary>
    public const string GroupId = "customer-upgraded-consumer";

    /// <inheritdoc />
    public Task Handle(IMessageContext context, CustomerUpgraded message)
    {
        log.LogInformation("<- {Topic}[{Partition}]@{Offset} key={Key} tier={Tier}",
            context.ConsumerContext.Topic,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset,
            context.Message.Key,
            message.Tier);

        return HandleAsync(message, context.ConsumerContext.WorkerStopped).AsTask();
    }

    /// <summary>Pure handling logic — visible for unit tests.</summary>
    public async ValueTask HandleAsync(CustomerUpgraded message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (string.IsNullOrWhiteSpace(message.CustomerId))
            throw new ArgumentException("CustomerId is required", nameof(message));
        if (string.IsNullOrWhiteSpace(message.Tier))
            throw new ArgumentException("Tier is required", nameof(message));

        await sink.AcceptAsync(message, cancellationToken);
    }
}
