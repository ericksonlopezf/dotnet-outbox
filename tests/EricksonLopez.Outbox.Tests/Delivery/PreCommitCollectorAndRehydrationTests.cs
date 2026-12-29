// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

#pragma warning disable CA2012
namespace EricksonLopez.Outbox.Tests.Delivery;

public sealed class PreCommitCollectorAndRehydrationTests
{
    private sealed record OrderConfirmedIntegrationEvent(Guid OrderId);

    private sealed class MinimalJsonOutboxSerializer : IOutboxSerializer
    {
        public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) =>
            Encoding.UTF8.GetBytes("{\"ok\":true}");

        public void Serialize<T>(T message, IBufferWriter<byte> writer)
        {
            var bytes = Encoding.UTF8.GetBytes("{\"ok\":true}");
            var span = writer.GetSpan(bytes.Length);
            bytes.CopyTo(span);
            writer.Advance(bytes.Length);
        }

        public T Deserialize<T>(ReadOnlySpan<byte> payload) => default!;
    }

    [Fact]
    public async Task ScopedOutboxCollector_StagesDistinctTenantAndCompanyAndFlushesPreCommit()
    {
        var repo = Substitute.For<IOutboxRepository>();
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(typeof(OrderConfirmedIntegrationEvent), out Arg.Any<string?>())
            .Returns(call =>
            {
                call[1] = "sales.order.confirmed.v1";
                return true;
            });

        ReadOnlyMemory<OutboxMessage> capturedBatch = default;
        repo.InsertBatchAsync(
                Arg.Do<ReadOnlyMemory<OutboxMessage>>(m => capturedBatch = m.ToArray()),
                Arg.Any<IOutboxTransactionContext>(),
                Arg.Any<CancellationToken>())
            .Returns(ValueTask.CompletedTask);

        var collector = new ScopedOutboxCollector(
            repo,
            new MinimalJsonOutboxSerializer(),
            resolver,
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics());

        var tenantId = "11111111-1111-7000-8000-000000000001";
        var companyId = "22222222-2222-7000-8000-000000000002";
        var meta = new OutboxMessageMetadata(
            correlationId: "corr-123",
            causationId: "caus-456",
            messageType: null,
            tenantId: tenantId,
            companyId: companyId);

        collector.Enqueue(new OrderConfirmedIntegrationEvent(Guid.CreateVersion7()), meta);
        collector.PendingCount.Should().Be(1);

        var txCtx = new OutboxTransactionContext(new object(), new object());
        var flushed = await collector.FlushBeforeCommitAsync(txCtx);

        flushed.Should().Be(1);
        collector.PendingCount.Should().Be(0);
        capturedBatch.Length.Should().Be(1);

        var stored = capturedBatch.Span[0];
        stored.MessageType.Should().Be("sales.order.confirmed.v1");
        stored.TenantId.Should().Be(tenantId);
        stored.CompanyId.Should().Be(companyId);

        var headersText = Encoding.UTF8.GetString(stored.Headers.Span);
        headersText.Should().Contain(tenantId);
        headersText.Should().Contain(companyId);

        // Verify OutboxChannel.BuildMetadata rehydrates both TenantId and CompanyId
        var headersDict = new Dictionary<string, string>(StringComparer.Ordinal);
        OutboxChannel.ParseHeadersFast(stored.Headers.Span, headersDict);
        var rehydratedMeta = OutboxChannel.BuildMetadata(stored with { TenantId = null, CompanyId = null }, headersDict);
        rehydratedMeta.TenantId.Should().Be(tenantId);
        rehydratedMeta.CompanyId.Should().Be(companyId);
    }

    [Fact]
    public async Task ScopedOutboxCollector_WithoutActiveTransaction_ThrowsFailClosedAndPreservesBuffer()
    {
        var repo = Substitute.For<IOutboxRepository>();
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(Arg.Any<Type>(), out Arg.Any<string?>())
            .Returns(call =>
            {
                call[1] = "evt.v1";
                return true;
            });

        var collector = new ScopedOutboxCollector(
            repo,
            new MinimalJsonOutboxSerializer(),
            resolver,
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics());

        collector.Enqueue(new OrderConfirmedIntegrationEvent(Guid.CreateVersion7()));

        var brokenCtx = Substitute.For<IOutboxTransactionContext>();
        brokenCtx.Connection.Returns((object?)null!);
        brokenCtx.Transaction.Returns((object?)null!);

        await Assert.ThrowsAsync<InvalidOperationException>(() => collector.FlushBeforeCommitAsync(brokenCtx).AsTask());
        collector.PendingCount.Should().Be(1);

        collector.Clear();
        collector.PendingCount.Should().Be(0);
        (await collector.FlushBeforeCommitAsync(new OutboxTransactionContext(new object(), new object()))).Should().Be(0);
    }

    [Fact]
    public async Task AmbientTransactionAndDispatchContextAccessors_PropagateAndRestoreScopesDeterministically()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IOutboxRepository>());
        services.AddSingleton<IOutboxSerializer, MinimalJsonOutboxSerializer>();
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(Arg.Any<Type>(), out Arg.Any<string?>())
            .Returns(c =>
            {
                c[1] = "evt.v1";
                return true;
            });
        services.AddSingleton(resolver);
        services.AddOutbox();

        await using var provider = services.BuildServiceProvider();
        var txAccessor = provider.GetRequiredService<IOutboxTransactionContextAccessor>();
        var dispatchAccessor = provider.GetRequiredService<IOutboxDispatchContextAccessor>();

        await using var scope = provider.CreateAsyncScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();

        txAccessor.Current.Should().BeNull();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            outbox.Publish(new OrderConfirmedIntegrationEvent(Guid.CreateVersion7()))
                .WithAmbientTransaction(txAccessor)
                .StoreAsync()
                .AsTask());

        var activeTx = new OutboxTransactionContext(new object(), new object());
        using (txAccessor.BeginScope(activeTx))
        {
            txAccessor.Current.Should().BeSameAs(activeTx);
            await outbox.Publish(new OrderConfirmedIntegrationEvent(Guid.CreateVersion7()))
                .WithAmbientTransaction(txAccessor)
                .WithTenantId("tenant-a")
                .WithCompanyId("company-b")
                .StoreAsync();
        }

        txAccessor.Current.Should().BeNull();

        dispatchAccessor.Current.Should().BeNull();
        var dispatchCtx = new OutboxDispatchTenantContext("tenant-a", "company-b", "TENANT");
        using (dispatchAccessor.BeginScope(dispatchCtx))
        {
            dispatchAccessor.Current.Should().Be(dispatchCtx);
            dispatchAccessor.Current!.Value.HasTenantOrCompanyScope.Should().BeTrue();
        }

        dispatchAccessor.Current.Should().BeNull();
    }

    [Fact]
    public void AmbientAccessors_WhenDisposedOutOfOrder_PreserveInnerScopeAndNeverResurrectDisposedOuterScope()
    {
        var txAccessor = new AmbientOutboxTransactionContextAccessor();
        var tx1 = new OutboxTransactionContext(new object(), new object());
        var tx2 = new OutboxTransactionContext(new object(), new object());

        var s1 = txAccessor.BeginScope(tx1);
        var s2 = txAccessor.BeginScope(tx2);

        // Dispose outer scope first (out of order)
        s1.Dispose();
        txAccessor.Current.Should().BeSameAs(tx2);

        // Now dispose inner scope -> must return to null, NOT disposed tx1
        s2.Dispose();
        txAccessor.Current.Should().BeNull();

        var dispatchAccessor = new AmbientOutboxDispatchContextAccessor();
        var d1 = new OutboxDispatchTenantContext("t1", null, "TENANT");
        var d2 = new OutboxDispatchTenantContext("t2", "c2", "TENANT");

        var ds1 = dispatchAccessor.BeginScope(d1);
        var ds2 = dispatchAccessor.BeginScope(d2);
        ds1.Dispose();
        dispatchAccessor.Current.Should().Be(d2);
        ds2.Dispose();
        dispatchAccessor.Current.Should().BeNull();
    }
}
