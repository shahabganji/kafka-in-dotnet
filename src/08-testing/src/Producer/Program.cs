using Microsoft.Extensions.DependencyInjection;
using Producer;
using Producer.Configs;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOptions<KafkaOptions>()
    .BindConfiguration(KafkaOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<ProducerOptions>()
    .BindConfiguration(ProducerOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddSingleton<ICustomerUpgradedFactory, CustomerUpgradedFactory>();
builder.Services.AddHostedService<KafkaProducerWorker>();

var app = builder.Build();

app.MapGet("/health", () => Results.Ok("ok"));

await app.RunAsync();

// Exposed for WebApplicationFactory<Program> in the integration-test project.
public partial class Program;
