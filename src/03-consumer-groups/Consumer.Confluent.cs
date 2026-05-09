#:package Confluent.Kafka@2.10.1

using Confluent.Kafka;

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

var instance = $"confluent-{Environment.ProcessId}";

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "orders-confluent",
    ClientId = instance,
    EnableAutoCommit = false,
    // EnableAutoOffsetStore = false, // no-op when EnableAutoCommit = false (the auto-commit timer is what reads the stored-offsets table)
    AutoOffsetReset = AutoOffsetReset.Earliest,
};

using var consumer = new ConsumerBuilder<string, string>(config)
    .SetPartitionsAssignedHandler((_, parts) =>
        Console.WriteLine($"[{instance}] assigned: [{string.Join(",", parts.Select(p => "p" + p.Partition.Value))}]"))
    .SetPartitionsRevokedHandler((_, parts) =>
        Console.WriteLine($"[{instance}] revoked: [{string.Join(",", parts.Select(p => "p" + p.Partition.Value))}]"))
    .Build();

consumer.Subscribe("orders");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"[{instance}] consumer started — group={config.GroupId}");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        Console.WriteLine($"[{instance}] <- p{result.Partition.Value}@{result.Offset.Value} key={result.Message.Key} value={result.Message.Value}");
        
        // consumer.StoreOffset(result);   // no-op when committing per-message via Commit(result); only relevant when EnableAutoCommit = true + EnableAutoOffsetStore = false
        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine($"[{instance}] consumer stopped.");
}
