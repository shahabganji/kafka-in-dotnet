#:package Confluent.Kafka@2.10.1

using Confluent.Kafka;

using var cts = new CancellationTokenSource();

Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};


var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
                ?? throw new InvalidOperationException(
                    "ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var config = new ProducerConfig
{
    BootstrapServers = bootstrap,

    // durability — Acks.All + idempotence is the safe default in Confluent.Kafka 2.x
    Acks = Acks.All, // alt: Acks.Leader (faster; leader-failover loss window)
    EnableIdempotence = true, // requires Acks.All

    // batching — when the background I/O thread flushes a batch
    LingerMs = 5,
    BatchSize = 1_048_576, // 1 MiB
    BatchNumMessages = 10_000,
};

using var producer = new ProducerBuilder<string, string>(config).Build();

var counter = 0;

const string topic = "hello-world";
Console.WriteLine($"producer started — broker={bootstrap} topic={topic}");

while (!cts.IsCancellationRequested)
{
    var key = $"greeting-{counter}";
    var value = $"Hello, Kafka #{counter} @ {DateTimeOffset.UtcNow:O}";

    var localCounter = counter;
    producer.Produce(topic, new Message<string, string> { Key = key, Value = value },
        result =>
        {
            Console.WriteLine(
                $"[{localCounter}]: NON-ASYNC -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={key}");
        });

    var result = await producer.ProduceAsync(
        topic,
        new Message<string, string> { Key = key, Value = value },
        cts.Token);

    Console.WriteLine(
        $"[{localCounter}]: ASYNC -> {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={key}");

    counter++;

    try
    {
        await Task.Delay(TimeSpan.FromSeconds(1), cts.Token);
    }
    catch (OperationCanceledException)
    {
        break;
    }
}

producer.Flush(TimeSpan.FromSeconds(5));

Console.WriteLine("producer stopped.");