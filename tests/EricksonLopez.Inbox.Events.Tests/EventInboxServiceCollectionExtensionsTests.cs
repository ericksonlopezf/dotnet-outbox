// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using NSubstitute.Core;
using Xunit;
using EventId = EricksonLopez.Events.Identifiers.EventId;

namespace EricksonLopez.Inbox.Events.Tests;

[Trait("Category", "Unit")]
public sealed class EventInboxServiceCollectionExtensionsTests
{
    public sealed record SampleOrderSubmitted(EventId Id, decimal Amount, DateTimeOffset OccurredAt) : IIntegrationEvent;

    public sealed class SampleOrderSubmittedHandler : IEventHandler<SampleOrderSubmitted>
    {
        public bool Handled { get; private set; }

        public ValueTask HandleAsync(SampleOrderSubmitted eventInstance, CancellationToken cancellationToken = default)
        {
            Handled = true;
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public void AddIdempotentEventHandler_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection services = null!;
        Action act = () => services.AddIdempotentEventHandler<SampleOrderSubmitted, SampleOrderSubmittedHandler>();
        var ex = act.Should().Throw<ArgumentNullException>().WithParameterName("services").Which;
        ex.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");
    }

    [Fact]
    public async Task AddIdempotentEventHandler_WithExplicitAndDefaultConsumerName_RegistersDecoratedHandler()
    {
        string? capturedConsumer = null;
        var inboxFilter = Substitute.For<IInboxConsumerFilter>();

        Func<CallInfo, ValueTask<bool>> callback = async callInfo =>
        {
            capturedConsumer = callInfo.ArgAt<string>(1);
            var handler = callInfo.ArgAt<Func<CancellationToken, ValueTask>>(2);
            var ct = callInfo.ArgAt<CancellationToken>(4);
            await handler(ct);
            return true;
        };

        inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callback);

        var services = new ServiceCollection();
        services.AddSingleton(inboxFilter);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddIdempotentEventHandler<SampleOrderSubmitted, SampleOrderSubmittedHandler>("CustomOrderConsumer");

        using (var sp = services.BuildServiceProvider())
        using (var scope = sp.CreateScope())
        {
            var handler = scope.ServiceProvider.GetRequiredService<IEventHandler<SampleOrderSubmitted>>();
            handler.Should().BeOfType<IdempotentEventHandler<SampleOrderSubmitted>>();

            var evt = new SampleOrderSubmitted(EventId.New(), 299.99m, DateTimeOffset.UtcNow);
            await handler.HandleAsync(evt);

            scope.ServiceProvider.GetRequiredService<SampleOrderSubmittedHandler>().Handled.Should().BeTrue();
            capturedConsumer.Should().Be("CustomOrderConsumer");
        }

        var defaultServices = new ServiceCollection();
        defaultServices.AddSingleton(inboxFilter);
        defaultServices.AddIdempotentEventHandler<SampleOrderSubmitted, SampleOrderSubmittedHandler>();

        using (var sp2 = defaultServices.BuildServiceProvider())
        using (var scope2 = sp2.CreateScope())
        {
            var handler2 = scope2.ServiceProvider.GetRequiredService<IEventHandler<SampleOrderSubmitted>>();
            var evt2 = new SampleOrderSubmitted(EventId.New(), 100m, DateTimeOffset.UtcNow);
            await handler2.HandleAsync(evt2);
            capturedConsumer.Should().Be(typeof(SampleOrderSubmittedHandler).FullName);
        }

        services.First(d => d.ServiceType == typeof(IEventHandler<SampleOrderSubmitted>)).Lifetime.Should().Be(ServiceLifetime.Scoped);
    }
}
