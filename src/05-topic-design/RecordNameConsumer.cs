#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// Consumer for the RecordNameStrategy demo.
// One topic, two record types — switch on the schema's full name to handle each.
// GenericRecord is the right deserializer here: SpecificRecord<T> would only
// work for one type and would crash on the other.

using Avro.Generic;
using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

const string Topic = "commerce-events-rn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "record-name-strategy-consumer",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
};

using var consumer = new ConsumerBuilder<string, GenericRecord>(config)
    .SetKeyDeserializer(Deserializers.Utf8)
    .SetValueDeserializer(new AvroDeserializer<GenericRecord>(registry).AsSyncOverAsync())
    .Build();

consumer.Subscribe(Topic);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"consumer-record-name started — broker={bootstrap} registry={registryUrl} group={config.GroupId}");
Console.WriteLine($"  topic: {Topic}");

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
            // The producer creates the topic on first write; ignore until it shows up.
            await Task.Delay(TimeSpan.FromMilliseconds(500), cts.Token);
            continue;
        }

        var rec = result.Message.Value;
        var fullName = rec.Schema.Fullname;

        // Print a short tail of the payload that's specific to each type.
        var hint = fullName switch
        {
            "Contracts.Order"     => $"total={rec["TotalAmount"]}",
            "Contracts.OrderItem" => $"sku={rec["Sku"]} qty={rec["Quantity"]}",
            _                     => "(unknown shape)"
        };

        Console.WriteLine(
            $"<- {result.Topic}[{result.Partition.Value}]@{result.Offset.Value}  schema={fullName}  key={result.Message.Key}  {hint}");

        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine("consumer-record-name stopped.");
}
