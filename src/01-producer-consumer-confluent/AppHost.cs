#:sdk Aspire.AppHost.Sdk@13.2.2
#:package Aspire.Hosting.AppHost@13.2.2
#:package Aspire.Hosting.Kafka@13.2.2

#pragma warning disable ASPIRECSHARPAPPS001

var builder = DistributedApplication.CreateBuilder(args);

var kafka = builder.AddKafka("kafka"); 

builder.AddCSharpApp("producer", "Producer.cs")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.AddCSharpApp("consumer", "Consumer.cs")
    .WithReference(kafka)
    .WaitFor(kafka);

builder.Build().Run();
