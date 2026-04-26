#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// SubjectNameStrategy.Record
// --------------------------
// subject = "<namespace>.<recordName>"   (Avro fullname)
//
// We co-locate TWO different record types on ONE topic to demonstrate the
// multi-type-per-topic capability that is the whole point of this strategy.
//
//   produce Order to     "commerce-events-rn"  → subject "Contracts.Order"
//   produce OrderItem to "commerce-events-rn"  → subject "Contracts.OrderItem"
//
// Note both subjects are GLOBAL — produce the same record type to a different
// topic and you reuse the same subject and the same schema.

using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

const string Topic = "commerce-events-rn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var serializerConfig = new AvroSerializerConfig
{
    SubjectNameStrategy = SubjectNameStrategy.Record,
    AutoRegisterSchemas = true
};

using var orderProducer = new ProducerBuilder<string, Order>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<Order>(registry, serializerConfig))
    .Build();

using var orderItemProducer = new ProducerBuilder<string, OrderItem>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<OrderItem>(registry, serializerConfig))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"producer-record-name started — broker={bootstrap} registry={registryUrl}");
Console.WriteLine($"  topic: {Topic}   strategy: RecordNameStrategy   types: Order, OrderItem");

var counter = 0;
while (!cts.IsCancellationRequested)
{
    var orderId = $"ord-{counter / 2:D5}";

    if (counter % 2 == 0)
    {
        var order = new Order
        {
            OrderId     = orderId,
            CustomerId  = $"cust-{counter / 2:D5}",
            PlacedAt    = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            TotalAmount = 39.98
        };
        var r = await orderProducer.ProduceAsync(Topic,
            new Message<string, Order> { Key = orderId, Value = order }, cts.Token);
        Console.WriteLine($"-> {r.Topic}[{r.Partition.Value}]@{r.Offset.Value}  Order      total={order.TotalAmount}");
    }
    else
    {
        var item = new OrderItem
        {
            OrderId   = orderId,
            Sku       = $"SKU-{counter:D4}",
            Quantity  = 1 + (counter % 3),
            UnitPrice = 19.99
        };
        var r = await orderItemProducer.ProduceAsync(Topic,
            new Message<string, OrderItem> { Key = orderId, Value = item }, cts.Token);
        Console.WriteLine($"-> {r.Topic}[{r.Partition.Value}]@{r.Offset.Value}  OrderItem  sku={item.Sku} qty={item.Quantity}");
    }

    counter++;
    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

orderProducer.Flush(TimeSpan.FromSeconds(5));
orderItemProducer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer-record-name stopped.");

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

    public partial class OrderItem : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"namespace\":\"Contracts\",\"name\":\"OrderItem\",\"fields\":[" +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"Sku\",\"type\":\"string\"}," +
            "{\"name\":\"Quantity\",\"type\":\"int\"}," +
            "{\"name\":\"UnitPrice\",\"type\":\"double\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string OrderId   { get; set; } = string.Empty;
        public string Sku       { get; set; } = string.Empty;
        public int    Quantity  { get; set; }
        public double UnitPrice { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => OrderId, 1 => Sku, 2 => Quantity, 3 => UnitPrice,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: OrderId   = (string)fieldValue; break;
                case 1: Sku       = (string)fieldValue; break;
                case 2: Quantity  = (int)fieldValue;    break;
                case 3: UnitPrice = (double)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
