#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

#pragma warning disable ASPIRECSHARPAPPS001

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka");

var topicInit = builder.AddContainer("topic-init", "confluentinc/confluent-local", "8.1.1")
        .WithEntrypoint("/bin/bash")
        .WithArgs("-c",
            "until kafka-topics --bootstrap-server kafka:9093 --list >/dev/null 2>&1; do echo 'waiting for kafka...'; sleep 1; done && " +
            "kafka-topics --bootstrap-server kafka:9093 --create --if-not-exists --topic orders --partitions 1 --replication-factor 1 && " +
            "kafka-topics --bootstrap-server kafka:9093 --create --if-not-exists --topic orders.DLT --partitions 1 --replication-factor 1 && " +
            "kafka-topics --bootstrap-server kafka:9093 --describe --topic orders && " +
            "kafka-topics --bootstrap-server kafka:9093 --describe --topic orders.DLT")
        .WaitFor(kafka)
        .WithParentRelationship(kafka)
    ;

builder.AddCSharpApp("producer", "Producer.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit);

builder.AddCSharpApp("consumer-dlq", "Consumer.Dlq.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit);

builder.AddCSharpApp("consumer-retry", "Consumer.Retry.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit);

builder.AddCSharpApp("consumer-inbox", "Consumer.Inbox.cs")
    .WithReference(kafka)
    .WaitForCompletion(topicInit);

builder.Build().Run();
