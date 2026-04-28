#:package Confluent.Kafka@2.10.1

using Confluent.Kafka;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var config = new ProducerConfig
{
    BootstrapServers = bootstrap,
};

using var producer = new ProducerBuilder<string, string>(config).Build();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

const string topic = "hello-world";
var counter = 0;

Console.WriteLine($"producer started — broker={bootstrap} topic={topic}");

while (!cts.IsCancellationRequested)
{
    var key = $"greeting-{counter}";
    var value = $"Hello, Kafka #{counter} @ {DateTimeOffset.UtcNow:O}";

    producer.Produce(topic, new Message<string, string> { Key = key, Value = value },
    result =>
    {
        Console.WriteLine($"NON-ASYNC -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={key}");
    });

    var result = await producer.ProduceAsync(
        topic,
        new Message<string, string> { Key = key, Value = value },
        cts.Token);

    Console.WriteLine($"ASYNC -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={key}");

    counter++;

    try { await Task.Delay(TimeSpan.FromSeconds(1), cts.Token); }
    catch (OperationCanceledException) { break; }
}

producer.Flush(TimeSpan.FromSeconds(5));
Console.WriteLine("producer stopped.");
