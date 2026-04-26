using Consumer;
using Contracts;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace UnitTests;

public class CustomerUpgradedHandlerTests
{
    [Fact]
    public async Task HandleAsync_forwards_valid_event_to_sink()
    {
        var sink = new Mock<ICustomerUpgradedSink>();
        var sut = new CustomerUpgradedHandler(sink.Object, NullLogger<CustomerUpgradedHandler>.Instance);

        var evt = CustomerUpgradedFakes.Faker(seed: 1).Generate();

        await sut.HandleAsync(evt, CancellationToken.None);

        sink.Verify(s => s.AcceptAsync(evt, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task HandleAsync_throws_when_message_is_null()
    {
        var sut = new CustomerUpgradedHandler(Mock.Of<ICustomerUpgradedSink>(), NullLogger<CustomerUpgradedHandler>.Instance);

        await Assert.ThrowsAsync<ArgumentNullException>(async () => await sut.HandleAsync(null!, CancellationToken.None));
    }

    [Fact]
    public async Task HandleAsync_rejects_blank_customer_id()
    {
        var sink = new Mock<ICustomerUpgradedSink>();
        var sut = new CustomerUpgradedHandler(sink.Object, NullLogger<CustomerUpgradedHandler>.Instance);

        var evt = new CustomerUpgraded { CustomerId = "  ", UpgradedAt = 1, Tier = "gold" };

        await Assert.ThrowsAsync<ArgumentException>(async () => await sut.HandleAsync(evt, CancellationToken.None));
        sink.Verify(s => s.AcceptAsync(It.IsAny<CustomerUpgraded>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task HandleAsync_rejects_blank_tier()
    {
        var sink = new Mock<ICustomerUpgradedSink>();
        var sut = new CustomerUpgradedHandler(sink.Object, NullLogger<CustomerUpgradedHandler>.Instance);

        var evt = new CustomerUpgraded { CustomerId = "cust-1", UpgradedAt = 1, Tier = "" };

        await Assert.ThrowsAsync<ArgumentException>(async () => await sut.HandleAsync(evt, CancellationToken.None));
        sink.Verify(s => s.AcceptAsync(It.IsAny<CustomerUpgraded>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public async Task InMemorySink_records_every_event()
    {
        var sink = new InMemoryCustomerUpgradedSink();
        var batch = CustomerUpgradedFakes.Faker(seed: 42).Generate(10);

        foreach (var evt in batch)
            await sink.AcceptAsync(evt, CancellationToken.None);

        Assert.Equal(10, sink.Received.Count);
        Assert.Equal(batch.Select(b => b.CustomerId), sink.Received.Select(r => r.CustomerId));
    }
}
