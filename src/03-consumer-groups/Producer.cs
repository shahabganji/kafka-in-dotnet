#:package Confluent.Kafka@2.10.1

#:property JsonSerializerIsReflectionEnabledByDefault=true

using System.Text.Json;
using Confluent.Kafka;

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

using var producer = new ProducerBuilder<string, string>(new ProducerConfig { BootstrapServers = bootstrap }).Build();



const string topic = "orders";
string[] customers =
[
    "alice", "bob", "carol", "dave", "erin", "frank",
    "grace", "henry", "iris", "jack", "karen", "leo",
    "mia", "nick", "olivia", "pat", "quinn", "rachel"
];
var counter = 0;

Console.WriteLine($"producer started — broker={bootstrap} topic={topic}");

while (!cts.IsCancellationRequested)
{
    var customer = customers[counter % customers.Length];
    var order = new Order(counter, customer, 10m * (counter + 1));
    var value = JsonSerializer.Serialize(order);

    var result = await producer.ProduceAsync(
        topic,
        new Message<string, string> { Key = customer, Value = value },
        cts.Token);

    Console.WriteLine($"-> {result.Topic}[p{result.Partition.Value}]@{result.Offset.Value} key={customer} #{counter}");

    counter++;

    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer stopped.");

public sealed record Order(int Number, string Customer, decimal Amount);
