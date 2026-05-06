using KafkaFlow;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Consumer;

/// <summary>
/// Owns the lifecycle of the KafkaFlow <see cref="IKafkaBus"/>. Starting the bus from a
/// <see cref="BackgroundService"/> (rather than from <c>Program.cs</c>) makes the consumer
/// a regular hosted worker — graceful shutdown is handled by the host, and the bus stops
/// before the process exits.
/// </summary>
public sealed class KafkaConsumerWorker(IServiceProvider services, ILogger<KafkaConsumerWorker> log) : BackgroundService
{
    private IKafkaBus? _bus;

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _bus = services.CreateKafkaBus();
        await _bus.StartAsync(stoppingToken);
        log.LogInformation("KafkaFlow bus started");

        try { await Task.Delay(Timeout.Infinite, stoppingToken); }
        catch (OperationCanceledException) { /* shutdown */ }
    }

    /// <inheritdoc />
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_bus is not null)
        {
            await _bus.StopAsync();
            log.LogInformation("KafkaFlow bus stopped");
        }

        await base.StopAsync(cancellationToken);
    }
}
