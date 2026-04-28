// See https://aka.ms/new-console-template for more information

using KafkaStreamGettingStarted.Producer;


var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddHostedService<ProducerBackgroundService>();

var app = builder.Build();
app.Run();
