using Contracts;
using KafkaFlow.Producers;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Producer;

/// <summary>
/// Background loop that emits <see cref="CustomerUpgraded"/> events one per <see cref="Interval"/> tick
/// to the configured KafkaFlow producer. Stops automatically once <see cref="MaxMessages"/> is reached
/// (or runs indefinitely when <see cref="MaxMessages"/> is <c>null</c>).
/// When a finite <see cref="MaxMessages"/> is set, the host application is asked to stop after the last
/// message so the process exits cleanly — this is what lets E2E tests wait for the producer to finish.
/// </summary>
public sealed class CustomerUpgradedProducerLoop(
    IProducerAccessor producers,
    ICustomerUpgradedFactory factory,
    IHostApplicationLifetime lifetime,
    ILogger<CustomerUpgradedProducerLoop> log) : BackgroundService
{
    /// <summary>Logical name of the KafkaFlow producer (registered in DI).</summary>
    public const string ProducerName = "customer-upgraded-producer";

    /// <summary>Topic the loop publishes to.</summary>
    public const string Topic = "customer-upgraded";

    /// <summary>Delay between two messages. Defaults to 1 second.</summary>
    public TimeSpan Interval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Stop after producing this many messages (inclusive). <c>null</c> = run forever.</summary>
    public int? MaxMessages { get; init; }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var producer = producers[ProducerName];
        var counter = 0;

        log.LogInformation("producer started — topic={Topic} max={Max}", Topic, MaxMessages?.ToString() ?? "∞");

        while (!stoppingToken.IsCancellationRequested && (MaxMessages is null || counter < MaxMessages))
        {
            var evt = factory.Create(counter);
            var result = await producer.ProduceAsync(evt.CustomerId, evt);

            log.LogInformation("-> {Topic}[{Partition}]@{Offset} key={Key} tier={Tier}",
                result.Topic, result.Partition.Value, result.Offset.Value, evt.CustomerId, evt.Tier);

            counter++;

            if (MaxMessages is not null && counter >= MaxMessages) break;

            try { await Task.Delay(Interval, stoppingToken); }
            catch (OperationCanceledException) { break; }
        }

        log.LogInformation("producer stopped — produced={Count}", counter);

        if (MaxMessages is not null && counter >= MaxMessages.Value)
            lifetime.StopApplication();
    }
}
