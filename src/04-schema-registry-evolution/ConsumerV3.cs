#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "customer-upgraded-consumer-v3",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
};

using var consumer = new ConsumerBuilder<string, CustomerUpgraded>(config)
    .SetKeyDeserializer(Deserializers.Utf8)
    .SetValueDeserializer(new AvroDeserializer<CustomerUpgraded>(registry).AsSyncOverAsync())
    .Build();

consumer.Subscribe("customer-upgraded");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"consumer-v3 started — broker={bootstrap} registry={registryUrl} group={config.GroupId} topic=customer-upgraded");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        var e = result.Message.Value;

        Console.WriteLine($"v3 <- {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={result.Message.Key} tier={e.Tier} points={e.LoyaltyPoints}");

        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine("consumer-v3 stopped.");
}

namespace Contracts
{
    // Inlined from generated/CustomerUpgradedV3.cs — keep in sync.
    public partial class CustomerUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}," +
            "{\"name\":\"Tier\",\"type\":\"string\"}," +
            "{\"name\":\"LoyaltyPoints\",\"type\":\"long\",\"default\":0}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public long UpgradedAt { get; set; }
        public string Tier { get; set; } = string.Empty;
        public long LoyaltyPoints { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => UpgradedAt,
            2 => Tier,
            3 => LoyaltyPoints,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: UpgradedAt = (long)fieldValue; break;
                case 2: Tier = (string)fieldValue; break;
                case 3: LoyaltyPoints = (long)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
