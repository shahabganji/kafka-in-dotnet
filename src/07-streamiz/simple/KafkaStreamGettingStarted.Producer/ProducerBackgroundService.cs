using Bogus;
using Confluent.Kafka;
using KafkaStreamGettingStarted.Contracts;

namespace KafkaStreamGettingStarted.Producer;

public partial class ProducerBackgroundService(IConfiguration configuration, ILogger<ProducerBackgroundService> logger)
    : BackgroundService
{
    static ProducerBackgroundService()
    {
        PersonFaker = new Faker<Transformer>()
            .RuleFor(x => x.Id, f => Guid.CreateVersion7())
            .RuleFor(x => x.Name, f => f.Name.FullName())
            .RuleFor(x => x.Email, f => f.Internet.Email())
            .RuleFor(x => x.BirthDate, f => f.Date.Past(100));
    }

    private static readonly Faker<Transformer> PersonFaker;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = configuration.GetConnectionString("broker"),
            Acks = Acks.All
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            var transformer = PersonFaker.Generate();

            using var producer = new ProducerBuilder<string, Transformer>(config)
                .SetKeySerializer(Serializers.Utf8)
                .SetValueSerializer(new SystemTextJsonSerializer<Transformer>())
                .Build();

            LogProducingMessage(logger, transformer);

            await producer.ProduceAsync("bu-transformation", new Message<string, Transformer> { Value = transformer },
                stoppingToken);
        }
    }

    [LoggerMessage(LogLevel.Information, "Producing message: {message}")]
    static partial void LogProducingMessage(ILogger<ProducerBackgroundService> logger, Transformer message);
}