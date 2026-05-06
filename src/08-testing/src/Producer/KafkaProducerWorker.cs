using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Producer.Configs;

namespace Producer;

/// <summary>
/// Confluent.Kafka-based worker that publishes <see cref="CustomerUpgraded"/> events to the
/// configured topic, encoding them as Avro through the Schema Registry.
/// On start it creates the topic if it does not exist (using the partition count from
/// <see cref="ProducerOptions"/>); when <see cref="ProducerOptions.MaxMessages"/> is set it
/// stops the host after the last produce so Aspire can observe a clean exit.
/// </summary>
public sealed class KafkaProducerWorker(
    IOptions<KafkaOptions> kafka,
    IOptions<ProducerOptions> producer,
    ICustomerUpgradedFactory factory,
    IHostApplicationLifetime lifetime,
    ILogger<KafkaProducerWorker> log) : BackgroundService
{
    private readonly KafkaOptions _kafka = kafka.Value;
    private readonly ProducerOptions _producer = producer.Value;

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await EnsureTopicAsync(stoppingToken);

        using var registry = new CachedSchemaRegistryClient(
            new SchemaRegistryConfig { Url = _kafka.SchemaRegistryUrl });

        using var avroProducer = new ProducerBuilder<string, CustomerUpgraded>(
                new ProducerConfig
                {
                    BootstrapServers = _kafka.BootstrapServers,
                    Acks = Acks.All,
                    EnableIdempotence = true,
                })
            .SetKeySerializer(Serializers.Utf8)
            .SetValueSerializer(new AvroSerializer<CustomerUpgraded>(
                registry,
                new AvroSerializerConfig { AutoRegisterSchemas = true }))
            .Build();

        log.LogInformation(
            "producer started — topic={Topic} partitions={Partitions} max={Max} interval={IntervalMs}ms",
            _producer.Topic, _producer.NumPartitions,
            _producer.MaxMessages?.ToString() ?? "∞", _producer.IntervalMs);

        var counter = 0;

        while (!stoppingToken.IsCancellationRequested
               && (_producer.MaxMessages is null || counter < _producer.MaxMessages))
        {
            var evt = factory.Create(counter);

            var result = await avroProducer.ProduceAsync(
                _producer.Topic,
                new Message<string, CustomerUpgraded> { Key = evt.CustomerId, Value = evt },
                stoppingToken);

            log.LogInformation("-> {Topic}[{Partition}]@{Offset} key={Key} tier={Tier}",
                result.Topic, result.Partition.Value, result.Offset.Value, evt.CustomerId, evt.Tier);

            counter++;

            if (_producer.MaxMessages is not null && counter >= _producer.MaxMessages) break;

            try { await Task.Delay(TimeSpan.FromMilliseconds(_producer.IntervalMs), stoppingToken); }
            catch (OperationCanceledException) { break; }
        }

        avroProducer.Flush(TimeSpan.FromSeconds(5));
        log.LogInformation("producer stopped — produced={Count}", counter);

        if (_producer.MaxMessages is not null && counter >= _producer.MaxMessages.Value)
            lifetime.StopApplication();
    }

    private async Task EnsureTopicAsync(CancellationToken cancellationToken)
    {
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = _kafka.BootstrapServers }).Build();

        try
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = _producer.Topic,
                    NumPartitions = _producer.NumPartitions,
                    ReplicationFactor = _producer.ReplicationFactor,
                }
            ]);

            log.LogInformation("created topic {Topic} (partitions={Partitions}, rf={Rf})",
                _producer.Topic, _producer.NumPartitions, _producer.ReplicationFactor);
        }
        catch (CreateTopicsException ex)
            when (ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            log.LogInformation("topic {Topic} already exists — skipping create", _producer.Topic);
        }
    }
}
