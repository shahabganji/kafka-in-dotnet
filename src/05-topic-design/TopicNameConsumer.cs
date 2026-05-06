#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// Consumer for the TopicNameStrategy demo.
// Subscribes to BOTH topics — orders-tn and customers-tn. Uses GenericRecord so
// the same code can deserialize both shapes; prints the schema's full name on
// every message so the audience can confirm which type each topic carries.

using Avro.Generic;
using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

const string OrdersTopic    = "orders-tn";
const string CustomersTopic = "customers-tn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "topic-name-strategy-consumer",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
};

using var consumer = new ConsumerBuilder<string, GenericRecord>(config)
    .SetKeyDeserializer(Deserializers.Utf8)
    .SetValueDeserializer(new AvroDeserializer<GenericRecord>(registry).AsSyncOverAsync())
    .Build();

consumer.Subscribe([OrdersTopic, CustomersTopic]);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"consumer-topic-name started — broker={bootstrap} registry={registryUrl} group={config.GroupId}");
Console.WriteLine($"  topics: {OrdersTopic}, {CustomersTopic}");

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
    Console.WriteLine("consumer-topic-name stopped.");
}
