using Dapper;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Consumer;

/// <summary>
/// Runs once at host startup, before any other hosted service, to ensure the
/// <c>customer_upgrades</c> table exists. Idempotent — safe to re-run on every boot.
/// Mirrors the <c>CreateTopicIfNotExists</c> pattern KafkaFlow uses for the topic.
/// Must be registered via <c>AddHostedService</c> <em>before</em> <see cref="KafkaConsumerWorker"/>
/// so the schema is in place before any message is delivered to the sink.
/// </summary>
public sealed class DatabaseInitializer(
    NpgsqlDataSource dataSource,
    ILogger<DatabaseInitializer> log) : IHostedService
{
    private const string CreateTableSql =
        """
        CREATE TABLE IF NOT EXISTS customer_upgrades (
            customer_id  TEXT        PRIMARY KEY,
            upgraded_at  TIMESTAMPTZ NOT NULL,
            tier         TEXT        NOT NULL,
            source       TEXT        NULL,
            age          INT         NULL
        )
        """;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await conn.ExecuteAsync(new CommandDefinition(CreateTableSql, cancellationToken: cancellationToken));
        log.LogInformation("postgres schema ready — customer_upgrades table ensured");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
