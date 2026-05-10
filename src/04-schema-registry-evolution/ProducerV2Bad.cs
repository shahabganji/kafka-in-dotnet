#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

// Intentionally AutoRegisterSchemas = true (the anti-pattern from the README) so
// the BACKWARD compat violation shows up at first publish: the registry rejects
// the auto-registration with HTTP 409 and the producer crashes. With
// AutoRegisterSchemas = false the failure mode is just "schema not found", which
// is less obvious to a demo audience.
using var producer = new ProducerBuilder<string, CustomerUpgraded>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<CustomerUpgraded>(
        registry,
        new AvroSerializerConfig { AutoRegisterSchemas = true }))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

const string topic = "customer-upgraded";
var tiers = new[] { "bronze", "silver", "gold", "platinum" };
var regions = new[] { "EU-WEST", "EU-CENTRAL", "US-EAST", "APAC" };
var counter = 0;

Console.WriteLine($"producer-v2-bad started — broker={bootstrap} registry={registryUrl} topic={topic}");
Console.WriteLine("schema: v2-bad — Region is REQUIRED with no default (BACKWARD-incompatible with v1).");
Console.WriteLine("expected: first ProduceAsync fails because the registry rejects the auto-registration.");

while (!cts.IsCancellationRequested)
{
    var customerId = $"cust-{counter:D5}";
    var evt = new CustomerUpgraded
    {
        CustomerId = customerId,
        UpgradedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        Tier = tiers[counter % tiers.Length],
        Region = regions[counter % regions.Length]
    };

    var result = await producer.ProduceAsync(
        topic,
        new Message<string, CustomerUpgraded> { Key = customerId, Value = evt },
        cts.Token);

    Console.WriteLine($"v2-bad -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={customerId} tier={evt.Tier} region={evt.Region}");

    counter++;
    try { await Task.Delay(TimeSpan.FromMilliseconds(100), cts.Token); }
    catch (OperationCanceledException) { break; }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer-v2-bad stopped.");

namespace Contracts
{
    // Inlined from a hypothetical generated/CustomerUpgradedV2Bad.cs.
    // Region is a plain (required) string with no default — that's what makes
    // this schema BACKWARD-incompatible with v1.
    public partial class CustomerUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}," +
            "{\"name\":\"Tier\",\"type\":\"string\"}," +
            "{\"name\":\"Region\",\"type\":\"string\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public long UpgradedAt { get; set; }
        public string Tier { get; set; } = string.Empty;
        public string Region { get; set; } = string.Empty;

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => UpgradedAt,
            2 => Tier,
            3 => Region,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: UpgradedAt = (long)fieldValue; break;
                case 2: Tier = (string)fieldValue; break;
                case 3: Region = (string)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
