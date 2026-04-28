#:package Confluent.Kafka@2.10.1

#:property JsonSerializerIsReflectionEnabledByDefault=true

using System.Text;
using System.Text.Json;
using Confluent.Kafka;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

const string topic = "orders";
const string MessageIdHeader = "message-id";

var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrap,
    Acks = Acks.All,
    EnableIdempotence = true,
};

using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

string[] customers =
[
    "alice", "bob", "carol", "dave", "erin", "frank", "grace", "henry"
];
var counter = 0;

Console.WriteLine($"producer started — broker={bootstrap} topic={topic}");

while (!cts.IsCancellationRequested)
{
    var customer = customers[counter % customers.Length];
    var order = new Order(counter, customer, 10m * (counter + 1));
    var payload = JsonSerializer.Serialize(order);
    var messageId = $"order-{counter}";

    var message = new Message<string, string>
    {
        Key = customer,
        Value = payload,
        Headers = new Headers { { MessageIdHeader, Encoding.UTF8.GetBytes(messageId) } },
    };

    var result = await producer.ProduceAsync(topic, message, cts.Token);
    Console.WriteLine($"-> {result.Topic}@{result.Offset.Value} id={messageId} key={customer} #{counter}");

    if (counter > 0 && counter % 5 == 0)
    {
        var dup = await producer.ProduceAsync(topic, message, cts.Token);
        Console.WriteLine($"-> {dup.Topic}@{dup.Offset.Value} id={messageId} key={customer} #{counter} (DUPLICATE)");
    }

    counter++;
    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer stopped.");

public sealed record Order(int Number, string Customer, decimal Amount);
