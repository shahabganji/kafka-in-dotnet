#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// SubjectNameStrategy.TopicRecord
// -------------------------------
// subject = "<topic>-<namespace>.<recordName>"
//
// SAME record type, TWO topics ⇒ TWO independent subjects. That independence
// is the whole point: the legacy `purchases-trn` topic and the new
// `interactions-trn` topic could (with separate AvroSerializer<T> instances)
// each carry a different schema for `Contracts.Order` without conflict.
// For demo simplicity we use the same .NET class on both topics — the audience
// sees TWO new subjects in the registry after this producer runs.
//
//   produce Order to "purchases-trn"     → subject "purchases-trn-Contracts.Order"
//   produce Order to "interactions-trn"  → subject "interactions-trn-Contracts.Order"

using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

const string PurchasesTopic    = "purchases-trn";
const string InteractionsTopic = "interactions-trn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var serializerConfig = new AvroSerializerConfig
{
    SubjectNameStrategy = SubjectNameStrategy.TopicRecord,
    AutoRegisterSchemas = true
};

using var orderProducer = new ProducerBuilder<string, Order>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<Order>(registry, serializerConfig))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"producer-topic-record-name started — broker={bootstrap} registry={registryUrl}");
Console.WriteLine($"  topics: {PurchasesTopic}, {InteractionsTopic}   strategy: TopicRecordNameStrategy");

var counter = 0;
while (!cts.IsCancellationRequested)
{
    var customerId = $"cust-{counter:D5}";
    var topic = counter % 2 == 0 ? PurchasesTopic : InteractionsTopic;

    var order = new Order
    {
        OrderId     = $"ord-{counter:D5}",
        CustomerId  = customerId,
        PlacedAt    = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        TotalAmount = 49.99 + (counter % 7)
    };

    var r = await orderProducer.ProduceAsync(topic,
        new Message<string, Order> { Key = customerId, Value = order }, cts.Token);
    Console.WriteLine($"-> {r.Topic}[{r.Partition.Value}]@{r.Offset.Value}  Order  total={order.TotalAmount}");

    counter++;
    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

orderProducer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer-topic-record-name stopped.");

namespace Contracts
{
    public partial class Order : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"namespace\":\"Contracts\",\"name\":\"Order\",\"fields\":[" +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"PlacedAt\",\"type\":\"long\"}," +
            "{\"name\":\"TotalAmount\",\"type\":\"double\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string OrderId    { get; set; } = string.Empty;
        public string CustomerId { get; set; } = string.Empty;
        public long   PlacedAt   { get; set; }
        public double TotalAmount{ get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => OrderId, 1 => CustomerId, 2 => PlacedAt, 3 => TotalAmount,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: OrderId     = (string)fieldValue; break;
                case 1: CustomerId  = (string)fieldValue; break;
                case 2: PlacedAt    = (long)fieldValue;   break;
                case 3: TotalAmount = (double)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
