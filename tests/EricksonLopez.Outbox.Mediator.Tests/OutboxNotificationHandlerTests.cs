// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Mediator;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Mediator.Tests;

public sealed class OutboxNotificationHandlerTests
{
    private readonly IOutbox _outbox = Substitute.For<IOutbox>();
    private readonly IOutboxTransactionContext _txContext = Substitute.For<IOutboxTransactionContext>();
    private readonly IOutboxMessageTypeResolver _typeResolver = new InMemoryMessageTypeResolver(
        [("OutboxSampleNotification", typeof(OutboxSampleNotification))]);

    [OutboxMessage("OutboxSampleNotification")]
    public sealed record OutboxSampleNotification(string Name) : INotification;

    public sealed record NonOutboxSampleNotification(string Name) : INotification;

    [Fact]
    public void Constructor_WhenOutboxNull_ThrowsArgumentNullException()
    {
        var act = () => new OutboxNotificationHandler<OutboxSampleNotification>(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("outbox");
    }

    [Fact]
    public void BackwardCompatibleConstructor_WhenOutboxNull_ThrowsArgumentNullException()
    {
        var act = () => new OutboxNotificationHandler<OutboxSampleNotification>(null!, _txContext);
        act.Should().Throw<ArgumentNullException>().WithParameterName("outbox");
    }

    [Fact]
    public async Task Handle_WhenNotificationNull_ThrowsArgumentNullException()
    {
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, _txContext);
        Func<Task> act = async () => await sut.Handle(null!, CancellationToken.None);
        (await act.Should().ThrowExactlyAsync<ArgumentNullException>()).WithParameterName("notification");
    }

    [Fact]
    public async Task Handle_WhenRegisteredInTypeResolverAndAmbientTransactionActive_StoresInOutbox()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, _typeResolver, accessor);
        var notification = new OutboxSampleNotification("UserRegistered");
        using var cts = new CancellationTokenSource();

        using (accessor.BeginScope(_txContext))
        {
            await sut.Handle(notification, cts.Token);
        }

        await _outbox.Received(1).StoreAsync(notification, _txContext, cts.Token);
    }

    [Fact]
    public async Task Handle_BackwardCompatibleConstructorWithExplicitTransaction_StoresInOutbox()
    {
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, _txContext);
        var notification = new OutboxSampleNotification("UserRegistered");
        using var cts = new CancellationTokenSource();

        await sut.Handle(notification, cts.Token);

        await _outbox.Received(1).StoreAsync(notification, _txContext, cts.Token);
    }

    [Fact]
    public async Task Handle_WhenNotificationIsOutboxMessageButNoTransactionExists_ThrowsInvalidOperationException()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, _typeResolver, accessor);
        var notification = new OutboxSampleNotification("UserRegistered");

        Func<Task> act = async () => await sut.Handle(notification, CancellationToken.None);

        await act.Should().ThrowExactlyAsync<InvalidOperationException>()
            .WithMessage("*OutboxSampleNotification*IOutboxTransactionContext*");
        await _outbox.DidNotReceive().StoreAsync(Arg.Any<OutboxSampleNotification>(), Arg.Any<IOutboxTransactionContext>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Handle_WhenTypeResolverPresentAndExplicitTransactionProvided_PrefersExplicitTransactionOverAmbient()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var ambientTx = Substitute.For<IOutboxTransactionContext>();
        var explicitTx = Substitute.For<IOutboxTransactionContext>();
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, _typeResolver, accessor, explicitTx);
        var notification = new OutboxSampleNotification("ExplicitWins");

        using (accessor.BeginScope(ambientTx))
        {
            await sut.Handle(notification, CancellationToken.None);
        }

        await _outbox.Received(1).StoreAsync(notification, explicitTx, CancellationToken.None);
        await _outbox.DidNotReceive().StoreAsync(notification, ambientTx, CancellationToken.None);
    }

    [Fact]
    public async Task Handle_WhenTypeResolverNullAndAmbientTransactionActive_StoresInOutbox()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, typeResolver: null, accessor, transactionContext: null);
        var notification = new OutboxSampleNotification("FallbackAmbient");

        using (accessor.BeginScope(_txContext))
        {
            await sut.Handle(notification, CancellationToken.None);
        }

        await _outbox.Received(1).StoreAsync(notification, _txContext, CancellationToken.None);
    }

    [Fact]
    public async Task Handle_WhenTypeResolverNullAndBothExplicitAndAmbientProvided_PrefersExplicitTransaction()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var ambientTx = Substitute.For<IOutboxTransactionContext>();
        var explicitTx = Substitute.For<IOutboxTransactionContext>();
        var sut = new OutboxNotificationHandler<OutboxSampleNotification>(_outbox, typeResolver: null, accessor, explicitTx);
        var notification = new OutboxSampleNotification("FallbackExplicitWins");

        using (accessor.BeginScope(ambientTx))
        {
            await sut.Handle(notification, CancellationToken.None);
        }

        await _outbox.Received(1).StoreAsync(notification, explicitTx, CancellationToken.None);
        await _outbox.DidNotReceive().StoreAsync(notification, ambientTx, CancellationToken.None);
    }

    [Fact]
    public async Task Handle_WhenNotificationNotRegisteredInTypeResolver_SkipsWithoutThrowingEvenWithoutTransaction()
    {
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var sut = new OutboxNotificationHandler<NonOutboxSampleNotification>(_outbox, _typeResolver, accessor);
        var notification = new NonOutboxSampleNotification("UserLoggedIn");

        await sut.Handle(notification, CancellationToken.None);

        await _outbox.DidNotReceive().StoreAsync(Arg.Any<NonOutboxSampleNotification>(), Arg.Any<IOutboxTransactionContext>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public void AddOutboxNotificationHandler_WhenServicesNull_ThrowsArgumentNullException()
    {
        Action act = () => OutboxMediatorServiceCollectionExtensions.AddOutboxNotificationHandler<OutboxSampleNotification>(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public async Task AddOutboxNotificationHandler_ResolvesFromDiAndUsesAmbientTransactionAccessor()
    {
        var services = new ServiceCollection();
        services.AddSingleton(_outbox);
        services.AddSingleton(_typeResolver);

        var returnedServices = services.AddOutboxNotificationHandler<OutboxSampleNotification>();
        returnedServices.Should().BeSameAs(services);

        var descriptor = services.FirstOrDefault(d => d.ServiceType == typeof(INotificationHandler<OutboxSampleNotification>));
        descriptor.Should().NotBeNull();
        descriptor!.Lifetime.Should().Be(ServiceLifetime.Transient);
        descriptor.ImplementationType.Should().Be<OutboxNotificationHandler<OutboxSampleNotification>>();

        using var provider = services.BuildServiceProvider();
        var accessor = provider.GetRequiredService<IOutboxTransactionContextAccessor>();
        var handler = provider.GetRequiredService<INotificationHandler<OutboxSampleNotification>>();
        handler.Should().BeOfType<OutboxNotificationHandler<OutboxSampleNotification>>();

        var notification = new OutboxSampleNotification("DiAmbient");
        using (accessor.BeginScope(_txContext))
        {
            await handler.Handle(notification, CancellationToken.None);
        }

        await _outbox.Received(1).StoreAsync(notification, _txContext, CancellationToken.None);
    }
}
