#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// Consumer for the TopicRecordNameStrategy demo.
// Subscribes to BOTH topics that carry Contracts.Order. Prints the topic and
// the schema's fullname per message — both topics show fullname=Contracts.Order
// but the underlying SUBJECTS differ ("purchases-trn-Contracts.Order" vs
// "interactions-trn-Contracts.Order"), which is exactly what the strategy buys.

using Avro.Generic;
using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

const string PurchasesTopic    = "purchases-trn";
const string InteractionsTopic = "interactions-trn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "topic-record-name-strategy-consumer",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
};

using var consumer = new ConsumerBuilder<string, GenericRecord>(config)
    .SetKeyDeserializer(Deserializers.Utf8)
    .SetValueDeserializer(new AvroDeserializer<GenericRecord>(registry).AsSyncOverAsync())
    .Build();

consumer.Subscribe([PurchasesTopic, InteractionsTopic]);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"consumer-topic-record-name started — broker={bootstrap} registry={registryUrl} group={config.GroupId}");
Console.WriteLine($"  topics: {PurchasesTopic}, {InteractionsTopic}");

try
{
    while (!cts.IsCancellationRequested)
    {
        ConsumeResult<string, GenericRecord> result;
        try
        {
            result = consumer.Consume(cts.Token);
        }
        catch (ConsumeException ex) when (ex.Error.Code == ErrorCode.UnknownTopicOrPart)
        {
            // The producer creates topics on first write; ignore until they show up.
            await Task.Delay(TimeSpan.FromMilliseconds(500), cts.Token);
            continue;
        }

        var rec = result.Message.Value;
        var fullName = rec.Schema.Fullname;

        Console.WriteLine(
            $"<- {result.Topic}[{result.Partition.Value}]@{result.Offset.Value}  schema={fullName}  key={result.Message.Key}");

        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine("consumer-topic-record-name stopped.");
}
