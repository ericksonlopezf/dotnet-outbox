// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.MediatR;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

#pragma warning disable CS0618 // Exercising deprecated MediatR adapter contracts per ADR-036

namespace EricksonLopez.Outbox.MediatR.Tests;

public sealed class OutboxNotificationPublisherTests
{
    [OutboxMessage("test.order.created")]
    public sealed record OrderCreatedNotification(Guid OrderId) : INotification;

    public sealed record FluentMappedNotification(string Code) : INotification;

    public sealed record PlainNotification(string Message) : INotification;

    [Fact]
    public void OutboxNotificationPublisher_ExposesActivatorUtilitiesConstructorForNonAotCompatibility()
    {
        var ctors = typeof(OutboxNotificationPublisher).GetConstructors();
        ctors.Should().Contain(c => c.IsDefined(typeof(Microsoft.Extensions.DependencyInjection.ActivatorUtilitiesConstructorAttribute), false));
    }

    [Fact]
    public void Constructor_NullOutbox_ThrowsArgumentNullException()
    {
        var act = () => new OutboxNotificationPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("outbox");

        var act2 = () => new OutboxNotificationPublisher(null!, Substitute.For<IOutboxTransactionContext>());
        act2.Should().Throw<ArgumentNullException>().WithParameterName("outbox");
    }

    [Fact]
    public async Task Publish_NullParameters_ThrowsArgumentNullException()
    {
        var outbox = Substitute.For<IOutbox>();
        var publisher = new OutboxNotificationPublisher(outbox);

        var act1 = () => publisher.Publish(null!, new PlainNotification("test"), CancellationToken.None);
        (await act1.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("handlerExecutors");

        var executors = new List<NotificationHandlerExecutor>();
        var act2 = () => publisher.Publish(executors, null!, CancellationToken.None);
        (await act2.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("notification");
    }

    [Fact]
    public async Task Publish_OutboxMessageWithTransaction_StoresConcreteTypeAndDispatchesToHandlers()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var publisher = new OutboxNotificationPublisher(outbox, txContext);
        using var cts = new CancellationTokenSource();

        var notification = new OrderCreatedNotification(Guid.NewGuid());
        bool handlerCalled = false;

        var handler = new NotificationHandlerExecutor(
            new object(),
            (_, _) =>
            {
                handlerCalled = true;
                return Task.CompletedTask;
            });

        var executors = new List<NotificationHandlerExecutor> { handler };

        await publisher.Publish(executors, notification, cts.Token);

        handlerCalled.Should().BeTrue();
        await outbox.Received(1).StoreAsync<OrderCreatedNotification>(notification, txContext, cts.Token);
    }

    [Fact]
    public async Task Publish_AgainstRealDefaultOutbox_SerializesConcreteNotificationTypeInsteadOfMarkerInterface()
    {
        var repository = new FakeOutboxRepository();
        var resolver = new InMemoryMessageTypeResolver(
        [
            ("test.order.created", typeof(OrderCreatedNotification)),
            ("fluent.notification", typeof(FluentMappedNotification))
        ]);
        var serializer = new DefaultOutboxJsonSerializer();
        var runtimeOptions = Options.Create(new OutboxRuntimeOptions { ThrowOnUnregisteredType = true });
        var defaultOutbox = new DefaultOutbox(repository, serializer, resolver, runtimeOptions, new OutboxMetrics());
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var txContext = Substitute.For<IOutboxTransactionContext>();

        var publisher = new OutboxNotificationPublisher(defaultOutbox, accessor, resolver);
        var orderId = Guid.NewGuid();
        var notification = new OrderCreatedNotification(orderId);
        var fluentNotification = new FluentMappedNotification("ABC-999");

        using (accessor.BeginScope(txContext))
        {
            await publisher.Publish([], notification, CancellationToken.None);
            await publisher.Publish([], fluentNotification, CancellationToken.None);
        }

        var pending = repository.Inner.GetPending();
        pending.Should().HaveCount(2);
        pending.Should().Contain(m =>
            m.MessageType == "test.order.created" &&
            Encoding.UTF8.GetString(m.Payload.ToArray()).Contains(orderId.ToString(), StringComparison.Ordinal));
        pending.Should().Contain(m =>
            m.MessageType == "fluent.notification" &&
            Encoding.UTF8.GetString(m.Payload.ToArray()).Contains("ABC-999", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Publish_PlainNotificationWithoutOutboxAttr_DoesNotStoreInOutbox()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var publisher = new OutboxNotificationPublisher(outbox, txContext);

        var notification = new PlainNotification("plain message");
        bool handlerCalled = false;

        var handler = new NotificationHandlerExecutor(
            new object(),
            (_, _) =>
            {
                handlerCalled = true;
                return Task.CompletedTask;
            });

        var executors = new List<NotificationHandlerExecutor> { handler };

        await publisher.Publish(executors, notification, CancellationToken.None);

        handlerCalled.Should().BeTrue();
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task Publish_OutboxNotificationWithoutTransaction_ThrowsInvalidOperationException()
    {
        var outbox = Substitute.For<IOutbox>();
        var publisher = new OutboxNotificationPublisher(outbox, transactionContext: null);

        var notification = new OrderCreatedNotification(Guid.NewGuid());
        bool handlerCalled = false;

        var handler = new NotificationHandlerExecutor(
            new object(),
            (_, _) =>
            {
                handlerCalled = true;
                return Task.CompletedTask;
            });

        var executors = new List<NotificationHandlerExecutor> { handler };

        Func<Task> act = async () => await publisher.Publish(executors, notification, CancellationToken.None);

        (await act.Should().ThrowExactlyAsync<InvalidOperationException>())
            .WithMessage("*OrderCreatedNotification*");
        handlerCalled.Should().BeFalse();
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public void AddOutboxMediatRPublisher_NullServices_ThrowsArgumentNullException()
    {
        Action act = () => OutboxMediatRServiceCollectionExtensions.AddOutboxMediatRPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public async Task AddOutboxMediatRPublisher_ResolvesPublisherBeforeAmbientTransactionStarts_AndStillCapturesAmbientTransaction()
    {
        var outbox = Substitute.For<IOutbox>();
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var services = new ServiceCollection();
        services.AddScoped(_ => outbox);
        var existingPublisher = Substitute.For<INotificationPublisher>();
        services.AddSingleton(existingPublisher);

        services.AddOutboxMediatRPublisher();

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();

        // Resolve INotificationPublisher BEFORE opening ambient transaction (mirrors MediatR IMediator constructor injection)
        var publishers = scope.ServiceProvider.GetServices<INotificationPublisher>().ToList();
        publishers.Should().HaveCount(1);
        publishers[0].Should().BeOfType<OutboxNotificationPublisher>();
        publishers[0].Should().NotBeSameAs(existingPublisher);

        var accessor = scope.ServiceProvider.GetRequiredService<IOutboxTransactionContextAccessor>();
        var notification = new OrderCreatedNotification(Guid.NewGuid());

        using (accessor.BeginScope(txContext))
        {
            await publishers[0].Publish([], notification, CancellationToken.None);
        }

        await outbox.Received(1).StoreAsync<OrderCreatedNotification>(notification, txContext, CancellationToken.None);
    }
}
