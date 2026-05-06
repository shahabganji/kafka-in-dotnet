#:package Confluent.Kafka@2.10.1

#:property JsonSerializerIsReflectionEnabledByDefault=true

using System.Text;
using System.Text.Json;
using Confluent.Kafka;

if (Environment.GetEnvironmentVariable("WARMUP") == "1") { Console.WriteLine("warmup complete."); return; }

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

const string Topic = "orders";
const string MessageIdHeader = "message-id";
var instance = $"inbox-{Environment.ProcessId}";

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "orders-inbox",
    ClientId = instance,
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe(Topic);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"[{instance}] consumer started — group={consumerConfig.GroupId}");

var inbox = new HashSet<string>();

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        var messageId = ReadHeader(result.Message.Headers, MessageIdHeader);

        if (messageId is null)
        {
            Console.WriteLine($"[{instance}] WARN  p{result.Partition.Value}@{result.Offset.Value} no message-id — cannot dedupe; committing");
            consumer.Commit(result);
            continue;
        }

        if (!inbox.Add(messageId))
        {
            Console.WriteLine($"[{instance}] DUP   p{result.Partition.Value}@{result.Offset.Value} id={messageId} — already processed, skipping");
            consumer.Commit(result);
            continue;
        }

        var order = JsonSerializer.Deserialize<Order>(result.Message.Value)
            ?? throw new InvalidOperationException("null order");
        Console.WriteLine($"[{instance}] OK    p{result.Partition.Value}@{result.Offset.Value} id={messageId} #{order.Number} (inbox={inbox.Count})");
        
        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine($"[{instance}] consumer stopped.");
}

static string? ReadHeader(Headers? headers, string key)
{
    if (headers is null) return null;
    return headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}

public sealed record Order(int Number, string Customer, decimal Amount);
