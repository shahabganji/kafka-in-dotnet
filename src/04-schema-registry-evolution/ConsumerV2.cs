#:package Confluent.Kafka@2.10.1
#:package Confluent.SchemaRegistry@2.10.1
#:package Confluent.SchemaRegistry.Serdes.Avro@2.10.1
#:package Apache.Avro@1.12.1

using System.Runtime.InteropServices;
using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Contracts;

// Force line-buffered stdout. Default is block-buffered when redirected to a pipe
// (which Aspire/DCP does), and the synchronous Consume() loop never yields long enough
// for the runtime to flush — so log lines disappear into the buffer until the process exits.
Console.SetOut(new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true });

var bootstrap = Environment.GetEnvironmentVariable("ConnectionStrings__broker")
    ?? throw new InvalidOperationException("ConnectionStrings__broker env var is not set — run under the Aspire orchestrator.");
var registryUrl = Environment.GetEnvironmentVariable("SchemaRegistry__Url")
    ?? throw new InvalidOperationException("SchemaRegistry__Url env var is not set — run under the Aspire orchestrator.");

using var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = registryUrl });

var config = new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "customer-upgraded-consumer",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
    SessionTimeoutMs = 6000,        // default 45000 — too slow to detect a dead consumer in a live demo
    HeartbeatIntervalMs = 2000,     // must be < SessionTimeoutMs / 3
};

using var consumer = new ConsumerBuilder<string, CustomerUpgraded>(config)
    .SetKeyDeserializer(Deserializers.Utf8)
    .SetValueDeserializer(new AvroDeserializer<CustomerUpgraded>(registry).AsSyncOverAsync())
    .Build();

consumer.Subscribe("customer-upgraded");

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
// Aspire's "Stop" sends SIGTERM. Without this handler the .NET runtime kills the
// process WITHOUT running the finally block, so consumer.Close() never sends
// LeaveGroup → broker waits SessionTimeoutMs to declare the consumer dead.
using var sigTerm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, ctx =>
{
    ctx.Cancel = true;   // suppress default OS-level termination
    cts.Cancel();        // break the consume loop → finally → consumer.Close() → LeaveGroup
});

Console.WriteLine($"consumer-v2 started — broker={bootstrap} registry={registryUrl} group={config.GroupId} topic=customer-upgraded");

try
{
    while (!cts.IsCancellationRequested)
    {
        var result = consumer.Consume(cts.Token);
        var e = result.Message.Value;

        // Avro resolution: producer-v1 messages → Region filled with default null; producer-v3 messages → Region filled with null,
        // LoyaltyPoints silently dropped (not in v2 reader).
        Console.WriteLine($"v2 <- {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} key={result.Message.Key} tier={e.Tier} region={e.Region ?? "(null)"}");

        try
        {
            consumer.Commit(result);
        }
        catch (KafkaException ex) when (
            ex.Error.Code == ErrorCode.IllegalGeneration ||
            ex.Error.Code == ErrorCode.UnknownMemberId ||
            ex.Error.Code == ErrorCode.RebalanceInProgress)
        {
            // Expected race during rebalance — our cached generation id is stale.
            // The protocol auto-recovers; next Consume() picks up the new generation.
            Console.WriteLine($"[rebalance] commit skipped — {ex.Error.Code}");
        }
    }
}
catch (OperationCanceledException) { /* shutdown */ }
finally
{
    consumer.Close();
    Console.WriteLine("consumer-v2 stopped.");
}

namespace Contracts
{
    // Inlined from generated/CustomerUpgradedV2.cs — keep in sync.
    public partial class CustomerUpgraded : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse(
            "{\"type\":\"record\",\"name\":\"CustomerUpgraded\",\"namespace\":\"Contracts\",\"fields\":[" +
            "{\"name\":\"CustomerId\",\"type\":\"string\"}," +
            "{\"name\":\"UpgradedAt\",\"type\":\"long\"}," +
            "{\"name\":\"Tier\",\"type\":\"string\"}," +
            "{\"name\":\"Region\",\"type\":[\"null\",\"string\"],\"default\":null}]}");

        public virtual global::Avro.Schema Schema => _SCHEMA;

        public string CustomerId { get; set; } = string.Empty;
        public long UpgradedAt { get; set; }
        public string Tier { get; set; } = string.Empty;
        public string? Region { get; set; }

        public virtual object Get(int fieldPos) => fieldPos switch
        {
            0 => CustomerId,
            1 => UpgradedAt,
            2 => Tier,
            3 => Region!,
            _ => throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()")
        };

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
                case 0: CustomerId = (string)fieldValue; break;
                case 1: UpgradedAt = (long)fieldValue; break;
                case 2: Tier = (string)fieldValue; break;
                case 3: Region = (string?)fieldValue; break;
                default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            }
        }
    }
}
