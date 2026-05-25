#:sdk Aspire.AppHost.Sdk@13.3.0
#:package Aspire.Hosting.AppHost@13.3.0
#:package Aspire.Hosting.Kafka@13.3.0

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

builder.AddCSharpApp("consumer-confluent", "Consumer.Confluent.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit)
    .WithExplicitStart()
    .WithReplicas(3);

builder.AddCSharpApp("consumer-kafkaflow", "Consumer.KafkaFlow.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit)
    .WithExplicitStart()
    .WithReplicas(2);

builder.Build().Run();
