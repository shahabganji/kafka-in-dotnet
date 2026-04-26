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

const string OrdersTopic = "orders";
const string OrderItemsTopic = "order-items";

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var producerCfg = new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All };
var avroCfg = new AvroSerializerConfig { AutoRegisterSchemas = false, UseLatestVersion = true };

using var orderProducer = new ProducerBuilder<string, Order>(producerCfg)
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<Order>(registry, avroCfg))
    .Build();

using var itemProducer = new ProducerBuilder<string, OrderItem>(producerCfg)
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<OrderItem>(registry, avroCfg))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

string[] customers = ["alice", "bob", "carol", "dave", "erin", "frank", "grace", "henry"];

// Item catalog — picked sequentially per order so the running total crosses 20 EUR around item 3.
(string Name, double Price)[] catalog =
[
    ("espresso",       3.50),
    ("croissant",      4.00),
    ("avocado-toast", 12.50),
    ("flat-white",     4.25),
    ("muffin",         3.75),
    ("orange-juice",   5.50),
];

Console.WriteLine($"producer started — broker={bootstrap} registry={registryUrl} orders={OrdersTopic} items={OrderItemsTopic}");

var orderCounter = 0;

while (!cts.IsCancellationRequested)
{
    var customerId = $"cust-{customers[orderCounter % customers.Length]}";
    var orderId = $"order-{orderCounter:D5}";
    var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    var order = new Order { OrderId = orderId, CustomerId = customerId, CreatedAt = now };

    var orderResult = await orderProducer.ProduceAsync(
        OrdersTopic,
        new Message<string, Order> { Key = orderId, Value = order },
        cts.Token);
    Console.WriteLine($"-> {orderResult.Topic}@{orderResult.Offset.Value} order={orderId} customer={customerId}");

    var itemCount = 4 + (orderCounter % 3);
    for (var i = 0; i < itemCount; i++)
    {
        if (cts.IsCancellationRequested) break;

        var (name, price) = catalog[(orderCounter + i) % catalog.Length];
        var item = new OrderItem
        {
            OrderId = orderId,
            ItemId = $"{orderId}-item-{i:D2}",
            ProductName = name,
            Price = price,
            Quantity = 1,
        };

        var itemResult = await itemProducer.ProduceAsync(
            OrderItemsTopic,
            new Message<string, OrderItem> { Key = orderId, Value = item },
            cts.Token);
        Console.WriteLine($"-> {itemResult.Topic}@{itemResult.Offset.Value} order={orderId} item={item.ItemId} price={price}");

        try { await Task.Delay(TimeSpan.FromMilliseconds(800), cts.Token); }
        catch (OperationCanceledException) { break; }
    }

    orderCounter++;
    try { await Task.Delay(TimeSpan.FromSeconds(2), cts.Token); }
    catch (OperationCanceledException) { break; }
}

orderProducer.Flush(TimeSpan.FromSeconds(5));
itemProducer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer stopped.");

namespace Contracts
{
    // Inlined from generated/Order.cs — keep in sync.
    public partial class Order : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"Order\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"CreatedAt\",\"type\":\"long\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string OrderId { get; set; } = string.Empty;
        public string CustomerId { get; set; } = string.Empty;
        public long CreatedAt { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => OrderId,
            1 => CustomerId,
            2 => CreatedAt,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: OrderId = (string)fieldValue; break;
                case 1: CustomerId = (string)fieldValue; break;
                case 2: CreatedAt = (long)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }

    // Inlined from generated/OrderItem.cs — keep in sync.
    public partial class OrderItem : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"OrderItem\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"ItemId\",\"type\":\"string\"}," +
            "{\"name\":\"ProductName\",\"type\":\"string\"}," +
            "{\"name\":\"Price\",\"type\":\"double\"}," +
            "{\"name\":\"Quantity\",\"type\":\"int\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string OrderId { get; set; } = string.Empty;
        public string ItemId { get; set; } = string.Empty;
        public string ProductName { get; set; } = string.Empty;
        public double Price { get; set; }
        public int Quantity { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => OrderId,
            1 => ItemId,
            2 => ProductName,
            3 => Price,
            4 => Quantity,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: OrderId = (string)fieldValue; break;
                case 1: ItemId = (string)fieldValue; break;
                case 2: ProductName = (string)fieldValue; break;
                case 3: Price = (double)fieldValue; break;
                case 4: Quantity = (int)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
