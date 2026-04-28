using KafkaStreamGettingStarted.Streaming;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<StreamingWorker>();

var host = builder.Build();
host.Run();