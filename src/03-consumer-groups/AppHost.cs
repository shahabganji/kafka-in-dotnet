#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

#pragma warning disable ASPIRECSHARPAPPS001

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka");

// One-shot bash sidecar: waits for the broker, creates the `orders` topic with 3 partitions, then exits.
// Uses the Aspire-internal listener (kafka:9093) — see KafkaServerResource.InternalEndpointName.
var topicInit = builder.AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
        .WithEntrypoint("/bin/bash")
        .WithArgs("-c",
            "until kafka-topics --bootstrap-server kafka:9093 --list >/dev/null 2>&1; do echo 'waiting for kafka...'; sleep 1; done && " +
            "kafka-topics --bootstrap-server kafka:9093 --create --if-not-exists --topic orders --partitions 3 --replication-factor 1 && " +
            "kafka-topics --bootstrap-server kafka:9093 --describe --topic orders")
        .WaitFor(kafka)
        .WithParentRelationship(kafka)
    ;

builder.AddCSharpApp("producer", "Producer.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit);

// Replicated consumers are launched via AddExecutable (`dotnet run --file <…>.cs`) instead
// of AddCSharpApp + WithReplicas. AddCSharpApp injects `--no-cache` which forces every
// replica to rebuild on launch; that triggers a CS2012 race on the shared runfile build
// outputs. Plain `dotnet run` shares the cached build across replicas — but only after
// the cache exists, so we run a one-shot warmup with WARMUP=1 first to populate it.
var workingDir = builder.AppHostDirectory;

var confluentWarmup = builder.AddExecutable(
        "consumer-confluent-warmup", "dotnet", workingDir, "run", "--file", "Consumer.Confluent.cs")
    .WithEnvironment("WARMUP", "1")
    .WaitForCompletion(topicInit);

var kafkaflowWarmup = builder.AddExecutable(
        "consumer-kafkaflow-warmup", "dotnet", workingDir, "run", "--file", "Consumer.KafkaFlow.cs")
    .WithEnvironment("WARMUP", "1")
    .WaitForCompletion(topicInit);

for (var i = 1; i <= 3; i++)
{
    builder.AddExecutable($"consumer-confluent-{i}", "dotnet", workingDir, "run", "--file", "Consumer.Confluent.cs")
        .WithReference(kafka)
        .WaitForCompletion(confluentWarmup);
}

for (var i = 1; i <= 2; i++)
{
    builder.AddExecutable($"consumer-kafkaflow-{i}", "dotnet", workingDir, "run", "--file", "Consumer.KafkaFlow.cs")
        .WithReference(kafka)
        .WaitForCompletion(kafkaflowWarmup);
}

builder.Build().Run();
