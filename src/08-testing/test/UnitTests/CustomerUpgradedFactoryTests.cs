using Producer;

namespace UnitTests;

public class CustomerUpgradedFactoryTests
{
    [Fact]
    public void Create_uses_zero_padded_customer_id()
    {
        var sut = new CustomerUpgradedFactory();

        var evt = sut.Create(7);

        Assert.Equal("cust-00007", evt.CustomerId);
    }

    [Theory]
    [InlineData(0, "bronze")]
    [InlineData(1, "silver")]
    [InlineData(2, "gold")]
    [InlineData(3, "platinum")]
    [InlineData(4, "bronze")]
    public void Create_rotates_tiers_deterministically(int counter, string expectedTier)
    {
        var sut = new CustomerUpgradedFactory();

        var evt = sut.Create(counter);

        Assert.Equal(expectedTier, evt.Tier);
    }

    [Fact]
    public void Create_uses_injected_time_provider()
    {
        var fixedNow = new DateTimeOffset(2026, 4, 26, 10, 0, 0, TimeSpan.Zero);
        var time = new FakeTimeProvider(fixedNow);
        var sut = new CustomerUpgradedFactory(time);

        var evt = sut.Create(0);

        Assert.Equal(fixedNow.ToUnixTimeMilliseconds(), evt.UpgradedAt);
    }

    [Fact]
    public void Create_with_negative_counter_throws()
    {
        var sut = new CustomerUpgradedFactory();

        Assert.Throws<ArgumentOutOfRangeException>(() => sut.Create(-1));
    }

    private sealed class FakeTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }
}
