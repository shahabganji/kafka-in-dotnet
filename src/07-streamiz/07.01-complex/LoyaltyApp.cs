#:package Streamiz.Kafka.Net@1.8.1
#:package Streamiz.Kafka.Net.SchemaRegistry.SerDes.Avro@1.8.1
#:package Apache.Avro@1.12.1

using Confluent.Kafka;
using Contracts;
using Streamiz.Kafka.Net;
using Streamiz.Kafka.Net.Crosscutting;
using Streamiz.Kafka.Net.SchemaRegistry.SerDes.Avro;
using Streamiz.Kafka.Net.SerDes;
using Streamiz.Kafka.Net.State;
using Streamiz.Kafka.Net.Stream;
using Streamiz.Kafka.Net.Table;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

var config = new StreamConfig<StringSerDes, StringSerDes>
{
    ApplicationId = "loyalty-streamiz",
    BootstrapServers = bootstrap,
    SchemaRegistryUrl = registryUrl,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    StateDir = Path.Combine(Path.GetTempPath(), $"loyalty-streamiz-{Environment.ProcessId}"),
};

var builder = new StreamBuilder();

// Source: order-items as a KStream keyed by orderId — every item is one record on the stream.
var items = builder.Stream(
    "order-items",
    new StringSerDes(),
    new SchemaAvroSerDes<OrderItem>());

// Source: orders as a KTable so each orderId resolves to its current Order (lookup table for the join).
var orders = builder.Table(
    "orders",
    new StringSerDes(),
    new SchemaAvroSerDes<Order>(),
    Materialized<string, Order, IKeyValueStore<Bytes, byte[]>>
        .Create(Stores.InMemoryKeyValueStore("orders-store")));

// GroupByKey: required hop before stateful aggregation; preserves the orderId key, no repartitioning.
var itemsByOrder = items.GroupByKey();

// Aggregate: maintain (Total, TriggeredEver, TriggeringNow) per order; TriggeringNow is true only on the update that first crosses 20 EUR.
var runningTotals = itemsByOrder.Aggregate(
    () => new OrderRunningTotal(0.0, false, false),
    (orderId, item, prev) =>
    {
        var newTotal = prev.Total + item.Price * item.Quantity;
        var crossing = !prev.TriggeredEver && newTotal >= 20.0;
        return new OrderRunningTotal(newTotal, prev.TriggeredEver || crossing, crossing);
    },
    Materialized<string, OrderRunningTotal, IKeyValueStore<Bytes, byte[]>>
        .Create(Stores.InMemoryKeyValueStore("order-running-totals"))
        .WithKeySerdes(new StringSerDes())
        .WithValueSerdes(new JsonSerDes<OrderRunningTotal>()));

// ToStream: turn the totals KTable into a change stream so we can react to each update as a record.
var totalsStream = runningTotals.ToStream();

// Filter: keep only the single update where the total just crossed the threshold — this is the dedupe step.
var triggers = totalsStream.Filter((orderId, total, _) => total.TriggeringNow);

// Join with KTable: enrich each trigger with the matching Order from the lookup table to pull the customerId.
var loyaltyEvents = triggers.Join(
    orders,
    (total, order) => new CustomerLoyaltyUpgraded
    {
        CustomerId = order.CustomerId,
        OrderId = order.OrderId,
        TotalAmount = total.Total,
        UpgradedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
    });

// Sink: write Avro-encoded events to the customer-loyalty-upgraded topic, still keyed by orderId.
loyaltyEvents.To(
    "customer-loyalty-upgraded",
    new StringSerDes(),
    new SchemaAvroSerDes<CustomerLoyaltyUpgraded>());

var topology = builder.Build();
var stream = new KafkaStream(topology, config);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); stream.Dispose(); };

Console.WriteLine($"loyalty-streamiz started — broker={bootstrap} registry={registryUrl}");
await stream.StartAsync(cts.Token);

// Aggregate state — JSON-serialized via Streamiz' built-in JsonSerDes<T> (uses Newtonsoft, requires `class`).
public sealed record OrderRunningTotal(double Total, bool TriggeredEver, bool TriggeringNow);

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

    // Inlined from generated/CustomerLoyaltyUpgraded.cs — keep in sync.
    public partial class CustomerLoyaltyUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerLoyaltyUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"OrderId\",\"type\":\"string\"}," +
            "{\"name\":\"TotalAmount\",\"type\":\"double\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public string OrderId { get; set; } = string.Empty;
        public double TotalAmount { get; set; }
        public long UpgradedAt { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => OrderId,
            2 => TotalAmount,
            3 => UpgradedAt,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: OrderId = (string)fieldValue; break;
                case 2: TotalAmount = (double)fieldValue; break;
                case 3: UpgradedAt = (long)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
