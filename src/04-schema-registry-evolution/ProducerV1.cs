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

using var producer = new ProducerBuilder<string, CustomerUpgraded>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<CustomerUpgraded>(
        registry,
        // AutoRegisterSchemas=true: producer registers its embedded schema on first send
        // and uses the returned id. Avoids LookupSchema-by-content, which fails against
        // Apicurio ccompat unless the registered bytes match the SDK's canonical form
        // exactly (a known interop quirk in Confluent.SchemaRegistry.Serdes 2.10.x).
        new AvroSerializerConfig { AutoRegisterSchemas = true }))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

const string topic = "customer-upgraded";
var tiers = new[] { "bronze", "silver", "gold", "platinum" };
var sources = new string?[] { "web", "mobile", "in-store", null, "partner" };
var counter = 0;

Console.WriteLine($"producer-v1 started — broker={bootstrap} registry={registryUrl} topic={topic}");

while (!cts.IsCancellationRequested)
{
    var customerId = $"cust-{counter:D5}";
    var evt = new CustomerUpgraded
    {
        CustomerId = customerId,
        UpgradedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        Tier = tiers[counter % tiers.Length],
        Source = sources[counter % sources.Length]
    };

    var result = await producer.ProduceAsync(
        topic,
        new Message<string, CustomerUpgraded> { Key = customerId, Value = evt },
        cts.Token);

    Console.WriteLine($"v1 -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={customerId} tier={evt.Tier} source={evt.Source ?? "(null)"}");

    counter++;
    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer-v1 stopped.");

namespace Contracts
{
    // Inlined from generated/CustomerUpgradedV1.cs — keep in sync.
    public partial class CustomerUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}," +
            "{\"name\":\"Tier\",\"type\":\"string\"}," +
            "{\"name\":\"Source\",\"type\":[\"null\",\"string\"],\"default\":null}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public long UpgradedAt { get; set; }
        public string Tier { get; set; } = string.Empty;
        public string? Source { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => UpgradedAt,
            2 => Tier,
            3 => Source!,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: UpgradedAt = (long)fieldValue; break;
                case 2: Tier = (string)fieldValue; break;
                case 3: Source = (string?)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
