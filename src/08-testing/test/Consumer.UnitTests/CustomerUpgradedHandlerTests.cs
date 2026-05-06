namespace Consumer.UnitTests;

/// <summary>
/// Pure unit tests for <see cref="CustomerUpgradedHandler"/> — exercises validation
/// and the sink-forwarding contract without spinning up Kafka or KafkaFlow.
/// </summary>
public class CustomerUpgradedHandlerTests
{
    private readonly ICustomerUpgradedSink _sink = Substitute.For<ICustomerUpgradedSink>();
    private readonly CustomerUpgradedHandler _handler;

    public CustomerUpgradedHandlerTests()
    {
        _handler = new CustomerUpgradedHandler(_sink, NullLogger<CustomerUpgradedHandler>.Instance);
    }

    [Fact]
    public async Task Handle_valid_message_forwards_to_sink_once()
    {
        var message = NewMessage();
        var ctx = NewContext();

        await _handler.Handle(ctx, message);

        await _sink.Received(1).AcceptAsync(message, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Handle_null_message_throws_ArgumentNullException_and_does_not_call_sink()
    {
        var ctx = NewContext();

        await Assert.ThrowsAsync<ArgumentNullException>(() => _handler.Handle(ctx, null!));

        await _sink.DidNotReceiveWithAnyArgs().AcceptAsync(default!, default);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task Handle_blank_CustomerId_throws_ArgumentException(string? customerId)
    {
        var message = NewMessage(customerId: customerId);
        var ctx = NewContext();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => _handler.Handle(ctx, message));
        Assert.Contains("CustomerId", ex.Message);
        await _sink.DidNotReceiveWithAnyArgs().AcceptAsync(default!, default);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("\t")]
    public async Task Handle_blank_Tier_throws_ArgumentException(string? tier)
    {
        var message = NewMessage(tier: tier);
        var ctx = NewContext();

        var ex = await Assert.ThrowsAsync<ArgumentException>(() => _handler.Handle(ctx, message));
        Assert.Contains("Tier", ex.Message);
        await _sink.DidNotReceiveWithAnyArgs().AcceptAsync(default!, default);
    }

    [Fact]
    public async Task Handle_propagates_cancellation_token_from_consumer_context_to_sink()
    {
        var message = NewMessage();
        using var cts = new CancellationTokenSource();
        var ctx = NewContext(workerStopped: cts.Token);

        await _handler.Handle(ctx, message);

        await _sink.Received(1).AcceptAsync(message, cts.Token);
    }

    private static CustomerUpgraded NewMessage(
        string? customerId = "cust-00001",
        string? tier = "gold",
        string? source = "web",
        int? age = 30) => new()
    {
        CustomerId = customerId!,
        UpgradedAt = DateTime.UtcNow,
        Tier = tier!,
        Source = source,
        Age = age,
    };

    private static IMessageContext NewContext(CancellationToken workerStopped = default)
    {
        var ctx = Substitute.For<IMessageContext>();
        var consumerCtx = Substitute.For<IConsumerContext>();

        // KafkaFlow.Message is sealed with ctor (object key, object value) — instantiate, don't mock.
        ctx.Message.Returns(new Message(key: "cust-00001", value: null!));
        ctx.ConsumerContext.Returns(consumerCtx);

        consumerCtx.Topic.Returns("customer-upgraded");
        consumerCtx.Partition.Returns(0);
        consumerCtx.Offset.Returns(0L);
        consumerCtx.WorkerStopped.Returns(workerStopped);

        return ctx;
    }
}
