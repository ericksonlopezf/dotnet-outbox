// Copyright © Erickson Lopez. MIT License.
#pragma warning disable CA2012
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests;

[EricksonLopez.Outbox.Contracts.OutboxMessage("forensic.order.v1")]
public sealed record ForensicOrderEvent(Guid Id, decimal Amount);

[JsonSerializable(typeof(ForensicOrderEvent))]
internal sealed partial class ForensicJsonContext : JsonSerializerContext;

public sealed class ForensicCoreRegressionTests
{
    [Fact]
    public async Task FW012_GracefulShutdownMidBatch_StillFlushesAlreadyAckedMessages()
    {
        using var cts = new CancellationTokenSource();
        var dispatchedToDb = new List<Guid>();

        var repo = Substitute.For<IOutboxRepository>();
        repo.MarkAsDispatchedAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                var ct = ci.ArgAt<CancellationToken>(1);
                ct.ThrowIfCancellationRequested();
                foreach (var m in ci.ArgAt<IReadOnlyList<OutboxMessage>>(0))
                {
                    dispatchedToDb.Add(m.Id);
                }
                return ValueTask.CompletedTask;
            });

        var publisher = Substitute.For<IBrokerPublisher>();
        int publishCalls = 0;
        publisher.PublishRawAsync(Arg.Any<OutboxMessage>(), Arg.Any<OutboxMessageMetadata>(), Arg.Any<DispatchContext>())
            .Returns(_ =>
            {
                if (Interlocked.Increment(ref publishCalls) == 1)
                {
                    cts.Cancel(); // Host triggers SIGTERM right after broker ACKs message 1
                }
                return ValueTask.FromResult(DispatchResult.Ok());
            });

        var services = new ServiceCollection();
        services.AddSingleton(repo);
        using var sp = services.BuildServiceProvider();

        var dispOpts = Options.Create(new OutboxDispatcherOptions { ChannelCapacity = 10, BatchSize = 10 });
        var runOpts = Options.Create(new OutboxRuntimeOptions());
        using var metrics = new OutboxMetrics();
        var channel = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            publisher,
            dispOpts,
            runOpts,
            metrics,
            sp.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            TimeProvider.System);

        var msg1 = CreateSampleMessage();
        var msg2 = CreateSampleMessage();
        await channel.WriteAsync(msg1, CancellationToken.None);
        await channel.WriteAsync(msg2, CancellationToken.None);

        await channel.ProcessMessagesAsync(cts.Token);

        dispatchedToDb.Should().Contain(msg1.Id, "already-ACKed broker message must be marked dispatched even when stoppingToken cancels mid-batch");
    }

    [Fact]
    public async Task FW015_Tier1RetryExhaustion_PreservesTransientShouldRetryForTier2DatabaseRetries()
    {
        var inner = Substitute.For<IBrokerPublisher>();
        inner.BrokerSystemName.Returns("rabbitmq");
        inner.PublishRawAsync(Arg.Any<OutboxMessage>(), Arg.Any<OutboxMessageMetadata>(), Arg.Any<DispatchContext>())
            .Returns(ValueTask.FromResult(DispatchResult.FailAndRetry(new TimeoutException("broker transient timeout"))));

        var policy = new FixedDelayRetryPolicy(Delay: TimeSpan.Zero, MaxAttempts: 2);
        var breaker = new CircuitBreakerState();
        var interceptor = new RetryDispatcherInterceptor(inner, policy, breaker, NullLogger<RetryDispatcherInterceptor>.Instance);

        ((IBrokerPublisher)interceptor).BrokerSystemName.Should().Be("rabbitmq", "decorator must forward inner BrokerSystemName");

        var msg = CreateSampleMessage();
        var result = await interceptor.PublishRawAsync(msg, default, new DispatchContext(CancellationToken.None, attempt: 1));

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue("exhausting fast in-memory Tier-1 retries on a transient error must delegate to Tier-2 durable SQL retries rather than FailFatal");
    }

    [Fact]
    public async Task FW017_CircuitBreakerHalfOpen_AllowsStrictlySingleProbeUnderConcurrency()
    {
        var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
        var breaker = new CircuitBreakerState(failureThreshold: 2, openDuration: TimeSpan.FromSeconds(30), timeProvider: fakeTime);

        breaker.RecordFailure();
        breaker.RecordFailure();
        breaker.State.Should().Be(CircuitState.Open);

        fakeTime.Advance(TimeSpan.FromSeconds(31));

        using var startGate = new ManualResetEventSlim(false);
        int allowedProbes = 0;
        var tasks = Enumerable.Range(0, 16).Select(_ => Task.Run(() =>
        {
            startGate.Wait();
            if (breaker.AllowRequest())
            {
                Interlocked.Increment(ref allowedProbes);
            }
        })).ToArray();

        startGate.Set();
        await Task.WhenAll(tasks);

        allowedProbes.Should().Be(1, "HalfOpen state must admit strictly 1 probe request to prevent thundering-herd stampedes");
    }

    [Fact]
    public async Task FW006_DefaultOutbox_RejectsDeliverAtWithinOneHourGraceDeadZone()
    {
        var fakeTime = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T00:00:00Z"));
        var repo = Substitute.For<IOutboxRepository>();
        var resolver = new InMemoryMessageTypeResolver(new[] { ("forensic.order.v1", typeof(ForensicOrderEvent)) });
        var serializer = new NativeAotJsonSerializer(ForensicJsonContext.Default);
        var opts = Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromDays(7) });
        using var metrics = new OutboxMetrics();

        var outbox = new DefaultOutbox(repo, serializer, resolver, opts, metrics, fakeTime);
        var tx = Substitute.For<IOutboxTransactionContext>();

        var unsafeDeliverAt = fakeTime.GetUtcNow().AddDays(7).AddMinutes(-10);

        Func<Task> act = async () => await outbox.StoreAsync(
            new ForensicOrderEvent(Guid.NewGuid(), 99.95m),
            tx,
            default,
            unsafeDeliverAt);

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task ManualOutboxDispatcher_WhenPublishFails_MarksMessageFailedInsteadOfFreezingInFlight()
    {
        var msg = CreateSampleMessage(headersJson: "{\"x-custom\":\"val1\"}");
        var repo = Substitute.For<IOutboxRepository>();
        repo.FetchPendingAsync(Arg.Any<int>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(new[] { msg }));

        OutboxMessageMetadata capturedMeta = default;
        var publisher = Substitute.For<IBrokerPublisher>();
        publisher.PublishRawAsync(Arg.Any<OutboxMessage>(), Arg.Any<OutboxMessageMetadata>(), Arg.Any<DispatchContext>())
            .Returns(ci =>
            {
                capturedMeta = ci.ArgAt<OutboxMessageMetadata>(1);
                return ValueTask.FromResult(DispatchResult.FailAndRetry(new InvalidOperationException("transient broker down")));
            });

        var services = new ServiceCollection();
        services.AddSingleton(repo);
        using var sp = services.BuildServiceProvider();
        var resolver = new InMemoryMessageTypeResolver(new[] { ("forensic.order.v1", typeof(ForensicOrderEvent)) });

        var manual = new ManualOutboxDispatcher(sp, publisher, resolver);
        var count = await manual.DispatchPendingAsync(repo, 10);

        count.Should().Be(0);
        capturedMeta.Entries.ToArray().Should().Contain(e => e.Key == "x-custom" && e.Value == "val1");
        await repo.Received(1).MarkAsFailedAsync(
            Arg.Is<IReadOnlyList<OutboxMessage>>(l => l.Count == 1 && l[0].Id == msg.Id),
            Arg.Any<string>(),
            false,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task OutboxHealthCheck_InRealDi_ResolvesRegisteredDispatcherAndSanitizesSecrets()
    {
        var repo = Substitute.For<IOutboxRepository>();
        repo.GetPendingCountAsync(Arg.Any<CancellationToken>())
            .Returns<ValueTask<long>>(_ => throw new InvalidOperationException("Host=db.prod;Password=TopSecretPassword123;Username=app"));

        var publisher = Substitute.For<IBrokerPublisher>();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(repo);
        services.AddSingleton(publisher);
        services.AddOutbox(_ => { });
        services.AddOutboxDispatcher();
        services.AddHealthChecks().AddOutbox();

        await using var sp = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var hcService = sp.GetRequiredService<HealthCheckService>();
        var report = await hcService.CheckHealthAsync();

        var entry = report.Entries["outbox"];
        entry.Data["dispatcher_state"].Should().NotBe("not_configured");
        if (entry.Data.TryGetValue("error", out var errObj) && errObj is string errStr)
        {
            errStr.Should().NotContain("TopSecretPassword123");
        }
    }

    [Fact]
    public void DefaultErrorSanitizer_RedactsRedisEmptyUserUriAndAzureSasSignature()
    {
        var sanitizer = new DefaultErrorSanitizer();
        var raw = "Failed connecting to redis://:MyRedisSecret99@cache.internal:6379 and SharedAccessSignature sr=sb://bus.servicebus.windows.net&sig=AbCdEfSecretSig%2B123%3D&se=170000";
        var clean = sanitizer.Sanitize(raw);

        clean.Should().NotContain("MyRedisSecret99");
        clean.Should().NotContain("AbCdEfSecretSig");
    }

    private static OutboxMessage CreateSampleMessage(string headersJson = "{}") =>
        new(
            Id: Guid.NewGuid(),
            MessageType: "forensic.order.v1",
            Payload: Encoding.UTF8.GetBytes("{\"Id\":\"00000000-0000-0000-0000-000000000001\",\"Amount\":10}"),
            CorrelationId: "corr-1",
            CausationId: "cause-1",
            Headers: Encoding.UTF8.GetBytes(headersJson),
            CreatedAt: DateTimeOffset.UtcNow,
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.InFlight,
            RetryCount: 0,
            Error: null);
}
