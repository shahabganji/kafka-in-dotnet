#:package Confluent.Kafka@2.10.1

#:property JsonSerializerIsReflectionEnabledByDefault=true

using System.Text;
using System.Text.Json;
using Confluent.Kafka;

if (Environment.GetEnvironmentVariable("WARMUP") == "1") { Console.WriteLine("warmup complete."); return; }

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__kafka")
    ?? throw new InvalidOperationException("ConnectionStrings__kafka env var is not set — run under the Aspire orchestrator.");

const string Topic = "orders";
const string DltTopic = "orders.DLT";
const string MessageIdHeader = "message-id";
const string DlqReasonHeader = "x-dlq-reason";
var instance = $"dlq-{Environment.ProcessId}";

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "orders-dlq",
    ClientId = instance,
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
};

var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrap,
    Acks = Acks.All,
    EnableIdempotence = true,
};

using var dltProducer = new ProducerBuilder<string, string>(producerConfig).Build();
using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();

consumer.Subscribe(Topic);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine($"[{instance}] consumer started — group={consumerConfig.GroupId}");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        var messageId = ReadHeader(result.Message.Headers, MessageIdHeader) ?? "<missing>";

        try
        {
            var order = JsonSerializer.Deserialize<Order>(result.Message.Value)
                ?? throw new InvalidOperationException("null order");

            if (order.Number % 4 == 0)
                throw new InvalidOperationException($"poison: order #{order.Number} fails business rule");

            Console.WriteLine($"[{instance}] OK   p{result.Partition.Value}@{result.Offset.Value} id={messageId} #{order.Number}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[{instance}] FAIL p{result.Partition.Value}@{result.Offset.Value} id={messageId} reason='{ex.Message}' -> {DltTopic}");

            var dltMessage = new Message<string, string>
            {
                Key = result.Message.Key,
                Value = result.Message.Value,
                Headers = new Headers(),
            };
            if (result.Message.Headers is not null)
                foreach (var h in result.Message.Headers)
                    dltMessage.Headers.Add(h.Key, h.GetValueBytes());
            dltMessage.Headers.Add(DlqReasonHeader, Encoding.UTF8.GetBytes(ex.Message));

            await dltProducer.ProduceAsync(DltTopic, dltMessage, cts.Token);
        }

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
