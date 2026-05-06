#:package Confluent.Kafka@2.10.1
#:package Polly.Core@8.6.4

#:property JsonSerializerIsReflectionEnabledByDefault=true

using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Polly;
using Polly.Retry;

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

var partitionKey = new ResiliencePropertyKey<int>("partition");
var offsetKey    = new ResiliencePropertyKey<long>("offset");
var messageIdKey = new ResiliencePropertyKey<string>("messageId");

var pipeline = new ResiliencePipelineBuilder()
    .AddRetry(new RetryStrategyOptions
    {
        ShouldHandle     = new PredicateBuilder().Handle<Exception>(),
        MaxRetryAttempts = MaxAttempts - 1,
        BackoffType      = DelayBackoffType.Exponential,
        UseJitter        = true,
        Delay            = TimeSpan.FromMilliseconds(200),
        OnRetry          = args =>
        {
            args.Context.Properties.TryGetValue(partitionKey, out var p);
            args.Context.Properties.TryGetValue(offsetKey,    out var o);
            args.Context.Properties.TryGetValue(messageIdKey, out var id);
            Console.WriteLine(
                $"[{instance}] RETRY p{p}@{o} id={id} " +
                $"attempt={args.AttemptNumber + 1}/{MaxAttempts} " +
                $"backoff={args.RetryDelay.TotalMilliseconds:F0}ms " +
                $"reason='{args.Outcome.Exception?.Message}'");
            return ValueTask.CompletedTask;
        }
    })
    .Build();

var consumeCallCount = 0;

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        consumeCallCount++;

        var failOnFirstAttempt = consumeCallCount % 2 == 1;
        var messageId = ReadHeader(result.Message.Headers, MessageIdHeader) ?? "<missing>";

        var ctx = ResilienceContextPool.Shared.Get(cts.Token);
        ctx.Properties.Set(partitionKey, result.Partition.Value);
        ctx.Properties.Set(offsetKey,    result.Offset.Value);
        ctx.Properties.Set(messageIdKey, messageId);

        try
        {
            var attempt = 0;
            await pipeline.ExecuteAsync((_, inst) =>
            {
                attempt++;
                if (failOnFirstAttempt && attempt == 1)
                    throw new TimeoutException("simulated transient (downstream 503)");

                var order = JsonSerializer.Deserialize<Order>(result.Message.Value)
                    ?? throw new InvalidOperationException("null order");

                Console.WriteLine($"[{inst}] OK    p{result.Partition.Value}@{result.Offset.Value} id={messageId} #{order.Number} attempt={attempt}");
                return ValueTask.CompletedTask;
            }, ctx, instance);
        }
        catch (OperationCanceledException) { break; }
        catch (Exception)
        {
            Console.WriteLine($"[{instance}] GIVEUP p{result.Partition.Value}@{result.Offset.Value} id={messageId} — exhausted retries; committing");
        }
        finally
        {
            ResilienceContextPool.Shared.Return(ctx);
        }

        Console.WriteLine($"[{instance}] COMMIT p{result.Partition.Value}@{result.Offset.Value} id={messageId}");
        consumer.Commit(result);
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine($"[{instance}] consumer stopped.");
}

return;

static string? ReadHeader(Headers? headers, string key)
{
    if (headers is null) return null;
    return headers.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
}

public sealed record Order(int Number, string Customer, decimal Amount);
