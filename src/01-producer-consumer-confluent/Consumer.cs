#:package Confluent.Kafka@2.10.1

using Confluent.Kafka;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "hello-world-consumer",
    EnableAutoCommit = true,
    AutoOffsetReset = AutoOffsetReset.Earliest, 
};

using var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("hello-world");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"consumer started — broker={bootstrap} group={config.GroupId} topic=hello-world");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);

        Console.WriteLine($"<- {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={result.Message.Key} value={result.Message.Value}");

        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine("consumer stopped.");
}
