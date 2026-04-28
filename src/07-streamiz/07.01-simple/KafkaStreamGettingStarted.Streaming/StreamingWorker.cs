using Confluent.Kafka;
using KafkaStreamGettingStarted.Contracts;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.Processors;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.Stream;

namespace KafkaStreamGettingStarted.Streaming;

public sealed partial class StreamingWorker(IConfiguration configuration, ILogger<StreamingWorker> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new StreamConfig<StringSerDes, JsonSerDes<Transformer>>()
        {
            ApplicationId = "root-to-fruits-stream",
            BootstrapServers = configuration.GetConnectionString("broker"),
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        var streamBuilder = new StreamBuilder();

        var sourceStream = streamBuilder.Stream<string, Transformer>("bu-transformation");
        sourceStream
            .MapValues(new EmailRedactor())
            .Peek((_, value, _) => LogRedactedEmailEmail(logger, value.Email))
            .To("bu-fruits-transformation", "Writing to fruits topic");


        var topology = streamBuilder.Build();

        var stream = new KafkaStream(topology, config);
        await stream.StartAsync(stoppingToken);
    }

    [LoggerMessage(LogLevel.Information, "Redacted email: {Email}")]
    static partial void LogRedactedEmailEmail(ILogger<StreamingWorker> logger, string email);
}

public sealed class EmailRedactor : IValueMapper<Transformer, Transformer>
{
    public Transformer Apply(Transformer value, IRecordContext context)
    {
        var index = value.Email.AsSpan().IndexOf('@');
        var converted = value with
        {
            Email = index > 0 ? "*****" + value.Email[index..] : "*****"
        };
        return converted;
    }
}