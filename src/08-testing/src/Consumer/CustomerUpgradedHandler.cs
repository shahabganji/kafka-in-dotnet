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
    /// <inheritdoc />
    public Task Handle(IMessageContext context, CustomerUpgraded message)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(message);

        log.LogInformation("<- {Topic}[{Partition}]@{Offset} key={Key} tier={Tier}",
            context.ConsumerContext.Topic,
            context.ConsumerContext.Partition,
            context.ConsumerContext.Offset,
            context.Message.Key,
            message.Tier);

        return HandleAsync(message, context.ConsumerContext.WorkerStopped).AsTask();
    }

    /// <summary>Pure handling logic — payload validation + sink forwarding.</summary>
    private async ValueTask HandleAsync(CustomerUpgraded message, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(message.CustomerId))
            throw new ArgumentException("CustomerId is required", nameof(message));
        if (string.IsNullOrWhiteSpace(message.Tier))
            throw new ArgumentException("Tier is required", nameof(message));

        await sink.AcceptAsync(message, cancellationToken);
    }
}
