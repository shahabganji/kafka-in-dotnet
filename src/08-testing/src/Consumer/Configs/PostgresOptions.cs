using System.ComponentModel.DataAnnotations;

namespace Consumer.Configs;

/// <summary>
/// Postgres connection settings for the side-effect store. Bound from the
/// <c>Postgres</c> section of <c>appsettings.json</c>; in Aspire-hosted runs the
/// connection string is bridged from the <c>customer-upgrades</c> resource set
/// up in <c>AppHost.cs</c>.
/// </summary>
public sealed class PostgresOptions
{
    /// <summary>Standard Npgsql connection string (host, port, db, username, password, …).</summary>
    [Required]
    public string ConnectionString { get; set; } = string.Empty;
}
