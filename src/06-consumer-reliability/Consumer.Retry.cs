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
const int MaxAttempts = 4;
var instance = $"retry-{Environment.ProcessId}";

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "orders-retry",
    ClientId = instance,
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    MaxPollIntervalMs = 600_000,
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe(Topic);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"[{instance}] consumer started — group={consumerConfig.GroupId}");

var consumeCallCount = 0;
var rng = new Random();

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        consumeCallCount++;

        var failOnFirstAttempt = consumeCallCount % 2 == 1;
        var messageId = ReadHeader(result.Message.Headers, MessageIdHeader) ?? "<missing>";
        var processed = false;

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            try
            {
                if (failOnFirstAttempt && attempt == 1)
                    throw new TimeoutException("simulated transient (downstream 503)");

                var order = JsonSerializer.Deserialize<Order>(result.Message.Value)
                    ?? throw new InvalidOperationException("null order");

                Console.WriteLine($"[{instance}] OK    p{result.Partition.Value}@{result.Offset.Value} id={messageId} #{order.Number} attempt={attempt}");
                processed = true;
                break;
            }
            catch (Exception ex) when (attempt < MaxAttempts)
            {
                var backoff = TimeSpan.FromMilliseconds(Math.Pow(2, attempt) * 100 + rng.Next(0, 100));
                Console.WriteLine($"[{instance}] RETRY p{result.Partition.Value}@{result.Offset.Value} id={messageId} attempt={attempt}/{MaxAttempts} backoff={backoff.TotalMilliseconds:F0}ms reason='{ex.Message}'");
                try { await Task.Delay(backoff, cts.Token); } catch (OperationCanceledException) { break; }
            }
        }

        if (!processed)
            Console.WriteLine($"[{instance}] GIVEUP p{result.Partition.Value}@{result.Offset.Value} id={messageId} — exhausted retries; committing");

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
