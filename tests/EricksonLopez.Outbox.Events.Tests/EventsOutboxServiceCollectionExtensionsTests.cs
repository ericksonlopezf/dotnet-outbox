// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Outbox.Events;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Events.Tests;

[Trait("Category", "Unit")]
public sealed class EventsOutboxServiceCollectionExtensionsTests
{
    private sealed class CustomTestTransactionProvider : IOutboxTransactionProvider
    {
        public IOutboxTransactionContext? CurrentTransaction => null;
    }

    private sealed record SampleAmbientEvent(string Name) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    [Fact]
    public void AddOutboxEventPublisher_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection services = null!;
        Action act = () => services.AddOutboxEventPublisher();
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddOutboxEventPublisher_Generic_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection services = null!;
        Action act = () => services.AddOutboxEventPublisher<CustomTestTransactionProvider>();
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddOutboxEventPublisher_RegistersAmbientTransactionProviderAndEventPublisher()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IOutbox>());
        services.AddOutboxEventPublisher();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var txProvider = scope.ServiceProvider.GetService<IOutboxTransactionProvider>();
        txProvider.Should().NotBeNull();
        txProvider.Should().BeOfType<AmbientOutboxTransactionProvider>();
        txProvider!.CurrentTransaction.Should().BeNull();

        var publisher = scope.ServiceProvider.GetService<IEventPublisher>();
        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<OutboxEventPublisher>();
    }

    [Fact]
    public async Task AddOutboxEventPublisher_WhenAmbientTransactionScopeActive_FlowsTransactionIntoPublisher()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();

        var services = new ServiceCollection();
        services.AddSingleton(outbox);
        services.AddOutboxEventPublisher();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var accessor = scope.ServiceProvider.GetRequiredService<IOutboxTransactionContextAccessor>();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var evt = new SampleAmbientEvent("order.created");

        using (accessor.BeginScope(txContext))
        {
            await publisher.PublishAsync(evt);
        }

        await outbox.Received(1).StoreAsync(
            evt,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m => m.MessageType == null && m.GetValue("x-event-id") == evt.Id.ToString()),
            null,
            default);
    }

    [Fact]
    public void AddOutboxEventPublisher_WhenCustomProviderAlreadyRegistered_PreservesCustomProvider()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IOutbox>());
        services.AddScoped<IOutboxTransactionProvider, CustomTestTransactionProvider>();
        services.AddOutboxEventPublisher();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var txProvider = scope.ServiceProvider.GetService<IOutboxTransactionProvider>();
        txProvider.Should().BeOfType<CustomTestTransactionProvider>();
    }

    [Fact]
    public void AddOutboxEventPublisher_Generic_RegistersCustomTransactionProviderAndEventPublisher()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IOutbox>());
        services.AddOutboxEventPublisher<CustomTestTransactionProvider>();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        var txProvider = scope.ServiceProvider.GetService<IOutboxTransactionProvider>();
        txProvider.Should().NotBeNull();
        txProvider.Should().BeOfType<CustomTestTransactionProvider>();

        var publisher = scope.ServiceProvider.GetService<IEventPublisher>();
        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<OutboxEventPublisher>();
    }
}
