using Contracts;
using Dapper;
using Npgsql;

namespace Consumer;

/// <summary>
/// Side-effect seam for the consumer. The handler delegates here so unit tests can
/// observe what the handler decides without spinning up Kafka.
/// </summary>
public interface ICustomerUpgradedSink
{
    /// <summary>Records that an event was processed.</summary>
    ValueTask AcceptAsync(CustomerUpgraded message, CancellationToken cancellationToken);
}

/// <summary>
/// Persists processed <see cref="CustomerUpgraded"/> events to the
/// <c>customer_upgrades</c> table via Dapper. Uses the shared <see cref="NpgsqlDataSource"/>
/// for connection pooling. Upserts on <c>customer_id</c> so replays and re-deliveries
/// converge to the latest state instead of erroring on the primary key.
/// </summary>
public sealed class PostgresCustomerUpgradedSink(NpgsqlDataSource dataSource) : ICustomerUpgradedSink
{
    private const string UpsertSql =
        """
        INSERT INTO customer_upgrades (customer_id, upgraded_at, tier, source, age)
        VALUES (@CustomerId, @UpgradedAt, @Tier, @Source, @Age)
        ON CONFLICT (customer_id) DO UPDATE
            SET upgraded_at = EXCLUDED.upgraded_at,
                tier        = EXCLUDED.tier,
                source      = EXCLUDED.source,
                age         = EXCLUDED.age
        """;

    /// <inheritdoc />
    public async ValueTask AcceptAsync(CustomerUpgraded message, CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await conn.ExecuteAsync(new CommandDefinition(
            UpsertSql,
            new
            {
                message.CustomerId,
                UpgradedAt = DateTime.SpecifyKind(message.UpgradedAt, DateTimeKind.Utc),
                message.Tier,
                message.Source,
                message.Age,
            },
            cancellationToken: cancellationToken));
    }
}
