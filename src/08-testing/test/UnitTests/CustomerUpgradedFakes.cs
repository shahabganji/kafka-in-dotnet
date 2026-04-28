using Bogus;
using Contracts;

namespace UnitTests;

/// <summary>Bogus faker shared across tests for valid <see cref="CustomerUpgraded"/> instances.</summary>
internal static class CustomerUpgradedFakes
{
    private static readonly string[] Tiers = ["bronze", "silver", "gold", "platinum"];
    private static readonly string?[] Sources = ["web", "mobile", "in-store", null, "partner"];

    public static Faker<CustomerUpgraded> Faker(int? seed = null)
    {
        var faker = new Faker<CustomerUpgraded>()
            .RuleFor(c => c.CustomerId, f => $"cust-{f.IndexFaker:D5}")
            .RuleFor(c => c.UpgradedAt, f => f.Date.RecentOffset().ToUnixTimeMilliseconds())
            .RuleFor(c => c.Tier, f => f.PickRandom(Tiers))
            .RuleFor(c => c.Source, f => f.PickRandom(Sources));

        if (seed is not null) faker.UseSeed(seed.Value);
        return faker;
    }
}
