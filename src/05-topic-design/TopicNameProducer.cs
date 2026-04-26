#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

// SubjectNameStrategy.Topic (the default)
// ---------------------------------------
// subject = "<topic>-value"
//
// One registered type per topic. We use TWO topics so the audience sees the
// pattern hold across more than one subject:
//
//   produce Order    → topic "orders-tn"     → subject "orders-tn-value"
//   produce Customer → topic "customers-tn"  → subject "customers-tn-value"

using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

const string OrdersTopic    = "orders-tn";
const string CustomersTopic = "customers-tn";

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var serializerConfig = new AvroSerializerConfig
{
    SubjectNameStrategy = SubjectNameStrategy.Topic,
    AutoRegisterSchemas = true
};

using var orderProducer = new ProducerBuilder<string, Order>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<Order>(registry, serializerConfig))
    .Build();

using var customerProducer = new ProducerBuilder<string, Customer>(
        new ProducerConfig { BootstrapServers = bootstrap, Acks = Acks.All })
    .SetKeySerializer(Serializers.Utf8)
    .SetValueSerializer(new AvroSerializer<Customer>(registry, serializerConfig))
    .Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"producer-topic-name started — broker={bootstrap} registry={registryUrl}");
Console.WriteLine($"  topics: {OrdersTopic}, {CustomersTopic}   strategy: TopicNameStrategy");

var counter = 0;
while (!cts.IsCancellationRequested)
{
    var customerId = $"cust-{counter:D5}";

    if (counter % 2 == 0)
    {
        var order = new Order
        {
            OrderId     = $"ord-{counter:D5}",
            CustomerId  = customerId,
            PlacedAt    = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            TotalAmount = 19.99 + (counter % 5)
        };
        var r = await orderProducer.ProduceAsync(OrdersTopic,
            new Message<string, Order> { Key = customerId, Value = order }, cts.Token);
        Console.WriteLine($"-> {r.Topic}[{r.Partition.Value}]@{r.Offset.Value}  Order  total={order.TotalAmount}");
    }
    else
    {
        var customer = new Customer
        {
            CustomerId  = customerId,
            DisplayName = $"Customer {counter}",
            Email       = $"cust{counter}@example.com"
        };
        var r = await customerProducer.ProduceAsync(CustomersTopic,
            new Message<string, Customer> { Key = customerId, Value = customer }, cts.Token);
        Console.WriteLine($"-> {r.Topic}[{r.Partition.Value}]@{r.Offset.Value}  Customer  email={customer.Email}");
    }

    counter++;
    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

orderProducer.Flush(TimeSpan.FromSeconds(5));
customerProducer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer-topic-name stopped.");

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

    public partial class Customer : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"namespace\":\"Contracts\",\"name\":\"Customer\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"DisplayName\",\"type\":\"string\"}," +
            "{\"name\":\"Email\",\"type\":\"string\"}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId  { get; set; } = string.Empty;
        public string DisplayName { get; set; } = string.Empty;
        public string Email       { get; set; } = string.Empty;

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId, 1 => DisplayName, 2 => Email,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId  = (string)fieldValue; break;
                case 1: DisplayName = (string)fieldValue; break;
                case 2: Email       = (string)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
