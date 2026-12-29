// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Delivery;

[Trait("Category", "Unit")]
public sealed partial class OutboxCoreMutationKillTests
{
    private sealed record PayloadItem(string Value);

    private sealed class DummyTx : IOutboxTransactionContext
    {
        public object Connection { get; } = new();
        public object Transaction { get; } = new();
    }

    [Fact]
    public async Task DefaultOutbox_StoreBatchDeadlineBoundariesPrecedenceReentrancyAndTracing_Covered()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero));
        var insertedBatches = new List<IReadOnlyList<OutboxMessage>>();
        var insertedSingles = new List<OutboxMessage>();

        var repo = new FakeRepository
        {
            OnInsertBatch = batch => insertedBatches.Add(batch.ToArray()),
            OnInsert = msg => insertedSingles.Add(msg)
        };

        var serializer = new NativeAotJsonSerializer(new TestOutboxJsonContext(new JsonSerializerOptions()));
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(typeof(PayloadItem), out Arg.Any<string?>()).Returns(ci =>
        {
            ci[1] = "payload.item";
            return true;
        });

        using var meter = new Meter("Test.DefaultOutbox." + Guid.NewGuid());
        var metrics = new OutboxMetrics();
        var tx = new DummyTx();

        // 1. StoreAsync(ReadOnlyMemory<T>) records batch metric & clears pooled array; IncludeMessageTypeTag=true exercised
        var recordedTags = new List<KeyValuePair<string, object?>>();
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (inst, listener) =>
        {
            if (inst.Meter.Name == "EricksonLopez.Outbox")
            {
                listener.EnableMeasurementEvents(inst);
            }
        };
        meterListener.SetMeasurementEventCallback<double>((inst, _, tags, _) =>
        {
            if (inst.Name == "messaging.outbox.store.duration")
            {
                foreach (var t in tags)
                {
                    recordedTags.Add(t);
                }
            }
        });
        meterListener.Start();

        var opts2h = Options.Create(new OutboxRuntimeOptions
        {
            MaxMessageAge = TimeSpan.FromHours(2),
            IncludeMessageTypeTag = true,
            MaxHeaderSizeInBytes = 8192
        });
        var outbox2h = new DefaultOutbox(repo, serializer, resolver, opts2h, metrics, clock);

        await outbox2h.StoreAsync<PayloadItem>(new[] { new PayloadItem("a"), new PayloadItem("b") }, tx);
        insertedBatches.Should().ContainSingle().Which.Should().HaveCount(2);
        recordedTags.Should().Contain(t => t.Key == "message_type" && (string?)t.Value == "batch");

        // 2. DeliverAt deadline boundary at exact MaxMessageAge = 2h: grace = 2h/10 = 12m => deadline = +1h48m
        //    +1h40m MUST succeed (if >= 2h used 1h grace, +1h40m would wrongly fail!); +1h48m MUST throw!
        await outbox2h.StoreAsync(new PayloadItem("ok-100m"), tx, default, clock.GetUtcNow().AddMinutes(100));
        Func<Task> exactDeadline = async () => await outbox2h.StoreAsync(new PayloadItem("bad-108m"), tx, default, clock.GetUtcNow().AddMinutes(108));
        var deadlineEx = await exactDeadline.Should().ThrowAsync<ArgumentOutOfRangeException>();
        deadlineEx.Which.Message.Should().Contain("MaxMessageAge").And.Contain("never delivered");

        // 3. TenantId / CompanyId fallback chain precedence + Activity TraceState / Baggage + non-empty traceparent skip
        using var actSource = new ActivitySource("Test.DefaultOutbox.Source." + Guid.NewGuid());
        using var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        using var parentAct = actSource.StartActivity("op");
        parentAct!.TraceStateString = "congo=t61rcWkgMzE";
        parentAct.AddBaggage("bag-k", "bag-v");

        // All precedence steps
        await outbox2h.StoreAsync(new PayloadItem("p1"), tx, new OutboxMessageMetadata(null, null, null, entries: new[]
        {
            new MetadataEntry("x-company-id", "c-x"),
            new MetadataEntry("company-id", "c-d"),
            new MetadataEntry("x-tenant-id", "t-x"),
            new MetadataEntry("tenant-id", "t-d")
        }), null);
        insertedSingles[^1].CompanyId.Should().Be("c-x");
        insertedSingles[^1].TenantId.Should().Be("t-x");
        var hdrP1 = Encoding.UTF8.GetString(insertedSingles[^1].Headers.Span);
        hdrP1.Should().Contain("\"traceparent\"").And.Contain("\"tracestate\":\"congo=t61rcWkgMzE\"").And.Contain("\"bag-k\":\"bag-v\"");

        await outbox2h.StoreAsync(new PayloadItem("p2"), tx, new OutboxMessageMetadata(null, null, null, entries: new[]
        {
            new MetadataEntry("company-id", "c-d"),
            new MetadataEntry("companyid", "c-flat"),
            new MetadataEntry("tenant-id", "t-d"),
            new MetadataEntry("traceparent", "custom-tp"),
            new MetadataEntry("tracestate", "custom-ts"),
            new MetadataEntry("bag-k", "override-bag")
        }), null);
        insertedSingles[^1].CompanyId.Should().Be("c-d");
        insertedSingles[^1].TenantId.Should().Be("t-d");
        var hdrP2 = Encoding.UTF8.GetString(insertedSingles[^1].Headers.Span);
        hdrP2.Should().Contain("\"traceparent\":\"custom-tp\"").And.Contain("\"tracestate\":\"custom-ts\"").And.Contain("\"bag-k\":\"override-bag\"");

        await outbox2h.StoreAsync(new PayloadItem("p3"), tx, new OutboxMessageMetadata(null, null, null, entries: new[]
        {
            new MetadataEntry("companyid", "c-flat"),
            new MetadataEntry("app.current_company_id", "c-app")
        }), null);
        insertedSingles[^1].CompanyId.Should().Be("c-flat");
        insertedSingles[^1].TenantId.Should().Be("c-flat");

        await outbox2h.StoreAsync(new PayloadItem("p4"), tx, new OutboxMessageMetadata(null, null, null, entries: new[]
        {
            new MetadataEntry("app.current_company_id", "c-app")
        }), null);
        insertedSingles[^1].CompanyId.Should().Be("c-app");
        insertedSingles[^1].TenantId.Should().Be("c-app");

        // 4. OutboxHeadersTooLargeException catch resets ThreadStatic Utf8JsonWriter & BufferWriter cleanly; large payload > 65536 triggers disposal
        var tinyHdrOpts = Options.Create(new OutboxRuntimeOptions { MaxHeaderSizeInBytes = 8, MaxPayloadSizeInBytes = 100000 });
        var tinyOutbox = new DefaultOutbox(repo, serializer, resolver, tinyHdrOpts, metrics, clock);
        Func<Task> hdrTooLarge = async () => await tinyOutbox.StoreAsync(new PayloadItem("x"), tx, new OutboxMessageMetadata(null, null, null, tenantId: "tenant-too-long"), null);
        await hdrTooLarge.Should().ThrowAsync<OutboxHeadersTooLargeException>();

        // After exception, normal store still succeeds cleanly
        await outbox2h.StoreAsync(new PayloadItem("after-err"), tx);

        // Large payload > 65536 triggers capacity > 65536 cleanup path
        var largePayloadOutbox = new DefaultOutbox(repo, serializer, resolver, Options.Create(new OutboxRuntimeOptions { MaxHeaderSizeInBytes = 8192, MaxPayloadSizeInBytes = 100000 }), metrics, clock);
        await largePayloadOutbox.StoreAsync(new PayloadItem(new string('A', 70000)), tx);

        // 5. Re-entrant serialization while StoreAsync is in flight
        DefaultOutbox? reentrantOutbox = null;
        var reentrantSerializer = new ReentrantSerializer(depth =>
        {
            if (depth == 0)
            {
                reentrantOutbox!.StoreAsync(new PayloadItem("inner"), tx, new OutboxMessageMetadata(null, null, "inner", tenantId: "t-in", companyId: "c-in"), null)
                    .AsTask().GetAwaiter().GetResult();
            }
        });
        reentrantOutbox = new DefaultOutbox(repo, reentrantSerializer, resolver, opts2h, metrics, clock);
        await reentrantOutbox.StoreAsync(new PayloadItem("outer"), tx, new OutboxMessageMetadata(null, null, "outer", tenantId: "t-out", companyId: "c-out"), null);
        insertedSingles.Select(x => x.MessageType).Should().Contain("inner").And.Contain("outer");
    }

    [Fact]
    public async Task ScopedOutboxCollector_And_AmbientAccessors_CoverGuardsOutOfOrderDisposalAndMetrics()
    {
        var batchInsertCalls = 0;
        var repo = new FakeRepository { OnInsertBatch = _ => batchInsertCalls++ };
        var serializer = new NativeAotJsonSerializer(new TestOutboxJsonContext(new JsonSerializerOptions()));
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(typeof(PayloadItem), out Arg.Any<string?>()).Returns(ci =>
        {
            ci[1] = "item";
            return true;
        });

        var metrics = new OutboxMetrics();
        var collector = new ScopedOutboxCollector(repo, serializer, resolver, Options.Create(new OutboxRuntimeOptions { IncludeMessageTypeTag = true }), metrics);

        Action nullEnq = () => collector.Enqueue<PayloadItem>(null!);
        nullEnq.Should().Throw<ArgumentNullException>();

        await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync((DbConnection)null!, Substitute.For<DbTransaction>()).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync(Substitute.For<DbConnection>(), null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync((IOutboxTransactionContext)null!).AsTask());

        var connOnlyNull = Substitute.For<IOutboxTransactionContext>();
        connOnlyNull.Connection.Returns((object?)null);
        connOnlyNull.Transaction.Returns(new object());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => collector.FlushBeforeCommitAsync(connOnlyNull).AsTask()))
            .Message.Should().Contain("Pre-commit outbox persistence requires");

        var txOnlyNull = Substitute.For<IOutboxTransactionContext>();
        txOnlyNull.Connection.Returns(new object());
        txOnlyNull.Transaction.Returns((object?)null);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => collector.FlushBeforeCommitAsync(txOnlyNull).AsTask()))
            .Message.Should().Contain("Pre-commit outbox persistence requires");

        // Flush empty collector returns 0 without hitting repo
        (await collector.FlushBeforeCommitAsync(new DummyTx())).Should().Be(0);
        batchInsertCalls.Should().Be(0);

        // DbConnection/DbTransaction overload + precommit_batch metric
        var recordedTags = new List<KeyValuePair<string, object?>>();
        using var ml = new MeterListener();
        ml.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == "EricksonLopez.Outbox") l.EnableMeasurementEvents(inst); };
        ml.SetMeasurementEventCallback<double>((inst, _, tags, _) => { if (inst.Name == "messaging.outbox.store.duration") foreach (var t in tags) recordedTags.Add(t); });
        ml.Start();

        var conn = Substitute.For<DbConnection>();
        var dbTx = Substitute.For<DbTransaction>();
        collector.Enqueue(new PayloadItem("x"));
        (await collector.FlushBeforeCommitAsync(conn, dbTx)).Should().Be(1);
        collector.PendingCount.Should().Be(0);
        recordedTags.Should().Contain(t => t.Key == "message_type" && (string?)t.Value == "precommit_batch");

        // AmbientOutboxTransactionContextAccessor out-of-order disposal + DbConnection guards
        var txAcc = new AmbientOutboxTransactionContextAccessor();
        Action nullBegin = () => txAcc.BeginScope(null!);
        nullBegin.Should().Throw<ArgumentNullException>();
        Action nullConn = () => txAcc.BeginScope(null!, dbTx);
        nullConn.Should().Throw<ArgumentNullException>();
        Action nullDbTx = () => txAcc.BeginScope(conn, null!);
        nullDbTx.Should().Throw<ArgumentNullException>();

        var t1 = new DummyTx();
        var t2 = new DummyTx();
        var t3 = new DummyTx();
        var s1 = txAcc.BeginScope(t1);
        var s2 = txAcc.BeginScope(t2);
        s1.Dispose(); // mark s1 disposed while s2 is current!
        txAcc.Current.Should().BeSameAs(t2);
        var s3 = txAcc.BeginScope(t3);
        s2.Dispose(); // intermediate disposed while s3 is current
        txAcc.Current.Should().BeSameAs(t3);
        s3.Dispose(); // unwinding s3 must skip BOTH disposed s2 and s1 -> null!
        txAcc.Current.Should().BeNull();

        using (txAcc.BeginScope(conn, dbTx))
        {
            txAcc.Current!.Transaction.Should().BeSameAs(dbTx);
        }
        txAcc.Current.Should().BeNull();

        // AmbientOutboxDispatchContextAccessor out-of-order disposal
        var dispAcc = new AmbientOutboxDispatchContextAccessor();
        var d1 = new OutboxDispatchTenantContext("t1", "c1", "TENANT");
        var d2 = new OutboxDispatchTenantContext("t2", "c2", "TENANT");
        var ds1 = dispAcc.BeginScope(d1);
        var ds2 = dispAcc.BeginScope(d2);
        ds1.Dispose();
        dispAcc.Current.Should().Be(d2);
        ds2.Dispose();
        dispAcc.Current.Should().BeNull();
    }

    [Fact]
    public async Task OptionsRetryCircuitBreakerJitterHealthCleanupBuilderAndChannel_CoverRemainingBranches()
    {
        // 1. OutboxOptions with RetryPolicy across all 3 UseBroker overloads, RouteGroup IEnumerable, UseTenantBrokerRouter
        var services = new ServiceCollection();
        services.AddLogging();
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        services.AddSingleton<TimeProvider>(clock);
        var innerPub = new FakePublisher();
        var routePub = new FakePublisher();
        var retryPolicy = RetryPolicy.Default;
        var cb = new CircuitBreakerState(3, TimeSpan.FromSeconds(5), clock);

        services.AddOutbox(opts =>
        {
            Action nullGroup = () => opts.RouteGroup((IEnumerable<string>)null!);
            nullGroup.Should().Throw<ArgumentNullException>();
            Action nullRouter = () => opts.UseTenantBrokerRouter((ITenantBrokerRouter)null!);
            nullRouter.Should().Throw<ArgumentNullException>();

            opts.UseBroker(innerPub, retryPolicy, cb);
            opts.UseBroker(_ => innerPub, retryPolicy, cb);
            opts.RouteGroup(new List<string> { "g1", "g2" }).ToPublisher(routePub);
            opts.UseTenantBrokerRouter<TestTenantRouter>();
        });

        using (var sp = services.BuildServiceProvider())
        {
            sp.GetRequiredService<IBrokerPublisher>().Should().BeOfType<RetryDispatcherInterceptor>();
            sp.GetRequiredService<ITenantBrokerRouter>().Should().BeOfType<TestTenantRouter>();
        }

        // UseBroker<TBroker> with retryPolicy
        var servicesT = new ServiceCollection();
        servicesT.AddLogging();
        servicesT.AddSingleton<TestBrokerStub>();
        servicesT.AddOutbox(opts => opts.UseBroker<TestBrokerStub>(retryPolicy, cb));
        using (var spT = servicesT.BuildServiceProvider())
        {
            spT.GetRequiredService<IBrokerPublisher>().Should().BeOfType<RetryDispatcherInterceptor>();
        }

        // 2. RetryDispatcherInterceptor guards & TimeProvider branch
        Action nullInner = () => _ = new RetryDispatcherInterceptor(null!, retryPolicy, cb, NullLogger<RetryDispatcherInterceptor>.Instance);
        nullInner.Should().Throw<ArgumentNullException>();
        Action nullPolicy = () => _ = new RetryDispatcherInterceptor(innerPub, null!, cb, NullLogger<RetryDispatcherInterceptor>.Instance);
        nullPolicy.Should().Throw<ArgumentNullException>();
        Action nullCb = () => _ = new RetryDispatcherInterceptor(innerPub, retryPolicy, null!, NullLogger<RetryDispatcherInterceptor>.Instance);
        nullCb.Should().Throw<ArgumentNullException>();
        Action nullLogger = () => _ = new RetryDispatcherInterceptor(innerPub, retryPolicy, cb, null!);
        nullLogger.Should().Throw<ArgumentNullException>();

        var interceptorWithClock = new RetryDispatcherInterceptor(innerPub, retryPolicy, cb, NullLogger<RetryDispatcherInterceptor>.Instance, clock);
        var msgStub = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), clock.GetUtcNow(), null, null, OutboxMessageStatus.Pending, 0, null);
        (await interceptorWithClock.PublishRawAsync(msgStub, new OutboxMessageMetadata(null, null, "t"), new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();

        // 3. CircuitBreakerState error message & HalfOpen probe recovery
        var cbHalf = new CircuitBreakerState(1, TimeSpan.FromSeconds(5), clock);
        cbHalf.AllowRequest().Should().BeTrue();
        cbHalf.RecordFailure(); // Closed -> Open
        cbHalf.AllowRequest().Should().BeFalse();
        clock.Advance(TimeSpan.FromSeconds(6));
        cbHalf.AllowRequest().Should().BeTrue(); // Open -> HalfOpen, probeInFlight=true
        cbHalf.AllowRequest().Should().BeFalse(); // probe already in flight
        cbHalf.RecordFailure(); // HalfOpen -> Open, probeInFlight=false
        clock.Advance(TimeSpan.FromSeconds(6));
        cbHalf.AllowRequest().Should().BeTrue(); // Open -> HalfOpen again!
        cbHalf.RecordSuccess();
        cbHalf.AllowRequest().Should().BeTrue();

        // 4. JitterRetryPolicy NaN / Overflow clamp at 24h
        var jitterOverflow = new JitterRetryPolicy(TimeSpan.FromDays(10), 25, 10.0, null, 0.0, () => 0.5);
        jitterOverflow.GetNextDelay(20).Should().Be(TimeSpan.FromHours(24));

        // 5. OutboxHealthCheck via IHostedService enumeration + fallback DefaultErrorSanitizer
        var scHealth = new ServiceCollection();
        var dispRepo = new FakeRepository
        {
            OnGetPendingCount = _ => throw new InvalidOperationException("Password=secret123")
        };
        var healthSp = scHealth.BuildServiceProvider();
        var scopeFactory = healthSp.GetRequiredService<IServiceScopeFactory>();
        var channelForHealth = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            innerPub,
            Options.Create(new OutboxDispatcherOptions()),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            scopeFactory,
            new DefaultErrorSanitizer(),
            clock);
        var hostDisp = new OutboxDispatcherBackgroundService(
            NullLogger<OutboxDispatcherBackgroundService>.Instance,
            new AdaptivePoller(
                healthSp,
                channelForHealth,
                Options.Create(new OutboxDispatcherOptions()),
                NullLogger<AdaptivePoller>.Instance,
                new OutboxMetrics(),
                clock),
            channelForHealth,
            Options.Create(new OutboxDispatcherOptions()),
            clock);
        // Register ONLY as IHostedService (not concrete type) and mark running
        typeof(OutboxDispatcherBackgroundService).GetField("_isRunning", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)?.SetValue(hostDisp, 1);
        scHealth.AddSingleton<IHostedService>(hostDisp);
        using var spHealth = scHealth.BuildServiceProvider();
        var hc = new OutboxHealthCheck(spHealth, dispRepo, Options.Create(new OutboxHealthCheckOptions()));
        var hRes = await hc.CheckHealthAsync(new HealthCheckContext());
        hRes.Status.Should().Be(HealthStatus.Unhealthy);
        hRes.Data["error"].ToString().Should().Contain("***REDACTED***");

        // 6. OutboxCleanupService BatchSize=0 clamping & multi-batch drain loop
        var purgeBatchSizes = new List<int>();
        var purgeCalls = 0;
        var firstPurgeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondPurgeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanRepo = new FakeRepository
        {
            OnPurge = batchSize =>
            {
                purgeBatchSizes.Add(batchSize);
                var callIndex = purgeCalls++;
                if (callIndex == 0)
                {
                    firstPurgeTcs.TrySetResult();
                    return 1;
                }

                secondPurgeTcs.TrySetResult();
                return 0;
            }
        };
        var scClean = new ServiceCollection();
        scClean.AddSingleton<IOutboxRepository>(cleanRepo);
        using var spClean = scClean.BuildServiceProvider();
        var cleanupClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cleanupSvc = new OutboxCleanupService(
            spClean,
            Options.Create(new OutboxCleanupOptions { Enabled = true, BatchSize = 0, CleanupInterval = TimeSpan.FromSeconds(10), RetentionPeriod = TimeSpan.FromMinutes(1) }),
            NullLogger<OutboxCleanupService>.Instance,
            cleanupClock);
        using var cleanCts = new CancellationTokenSource();
        await cleanupSvc.StartAsync(cleanCts.Token);
        for (var spin = 0; spin < 200 && !firstPurgeTcs.Task.IsCompleted; spin++)
        {
            await Task.Delay(15);
            if (!firstPurgeTcs.Task.IsCompleted)
            {
                cleanupClock.Advance(TimeSpan.FromSeconds(10));
            }
        }

        await firstPurgeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        for (var spin = 0; spin < 100 && !secondPurgeTcs.Task.IsCompleted; spin++)
        {
            await Task.Delay(15);
            if (!secondPurgeTcs.Task.IsCompleted)
            {
                cleanupClock.Advance(TimeSpan.FromMilliseconds(50));
            }
        }

        await secondPurgeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await cleanupSvc.StopAsync(CancellationToken.None);
        purgeBatchSizes.Should().HaveCount(2).And.OnlyContain(b => b == 0);

        // 7. DispatchContext empty fallback & NativeAotJsonSerializer / DefaultOutboxJsonSerializer null guards
        var rtr = Substitute.For<ITenantBrokerRouter>();
        rtr.ResolveDestination("t", "base", "evt").Returns("   ");
        new DispatchContext(CancellationToken.None, 1, rtr).ResolveDestination("t", "base", "evt").Should().Be("base");
        Action nullSerCtor = () => _ = new NativeAotJsonSerializer(null!);
        nullSerCtor.Should().Throw<ArgumentNullException>();
        var ser = new NativeAotJsonSerializer(new TestOutboxJsonContext(new JsonSerializerOptions()));
        Action nullBuf = () => ser.Serialize(new PayloadItem("a"), null!);
        nullBuf.Should().Throw<ArgumentNullException>();
        var defSer = new DefaultOutboxJsonSerializer();
        Action nullDefBuf = () => defSer.Serialize(new PayloadItem("a"), null!);
        nullDefBuf.Should().Throw<ArgumentNullException>();

        // 8. OutboxMessageBuilder guards
        var outboxForBuilder = new DefaultOutbox(new FakeRepository(), ser, Substitute.For<IOutboxMessageTypeResolver>(), Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics(), clock);
        Action nullAcc = () => outboxForBuilder.Publish(new PayloadItem("a")).WithAmbientTransaction(null!);
        nullAcc.Should().Throw<ArgumentNullException>();
        Action nullComp = () => outboxForBuilder.Publish(new PayloadItem("a")).WithCompanyId(null!);
        nullComp.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public async Task OutboxChannel_SelectorLeaseRenewalExecutionPlaneMetadataClockSkewAndCancelGrace_Covered()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero));
        var defaultPub = new FakePublisher();
        var routedPub = new FakePublisher();

        var selector = Substitute.For<IBrokerSelector>();
        selector.GetPublisher(Arg.Any<OutboxMessage>()).Returns(routedPub);

        var accessor = Substitute.For<IOutboxDispatchContextAccessor>();
        var capturedScopes = new List<OutboxDispatchTenantContext>();
        accessor.BeginScope(Arg.Do<OutboxDispatchTenantContext>(c => capturedScopes.Add(c))).Returns(Substitute.For<IDisposable>());

        var renewCalls = new List<(IReadOnlyList<OutboxMessage> Msgs, CancellationToken Ct)>();
        var failedCts = new List<bool>();
        var repo = new FakeRepository
        {
            OnRenew = (msgs, ct) => renewCalls.Add((msgs, ct)),
            OnMarkFailed = ct => failedCts.Add(ct.IsCancellationRequested)
        };

        var sc = new ServiceCollection();
        sc.AddSingleton<IOutboxRepository>(repo);
        sc.AddSingleton<IOutboxDispatchContextAccessor>(Substitute.For<IOutboxDispatchContextAccessor>());
        await using var sp = sc.BuildServiceProvider();

        // Metrics listener checking failure tags & non-negative queue duration
        var failureTags = new System.Collections.Concurrent.ConcurrentBag<KeyValuePair<string, object?>>();
        var queueDurations = new System.Collections.Concurrent.ConcurrentBag<double>();
        using var ml = new MeterListener();
        ml.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == "EricksonLopez.Outbox") l.EnableMeasurementEvents(inst); };
        ml.SetMeasurementEventCallback<long>((inst, _, tags, _) => { if (inst.Name == "messaging.outbox.dispatch.errors") foreach (var t in tags) failureTags.Add(t); });
        ml.SetMeasurementEventCallback<double>((inst, val, _, _) => { if (inst.Name == "messaging.outbox.message.queue_duration") queueDurations.Add(val); });
        ml.Start();

        using var actSource = new ActivitySource("Test.OutboxChannel." + Guid.NewGuid());
        Activity? startedDispatchAct = null;
        using var actListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "EricksonLopez.Outbox",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = a =>
            {
                if (a.TraceId.ToHexString() == "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                {
                    startedDispatchAct = a;
                }
            }
        };
        ActivitySource.AddActivityListener(actListener);

        // 1. AutoLeaseRenewal=true with ReclaimTimeout=90ms (90/3=30ms < 50ms -> clamped to 50ms!)
        var dispOpts = Options.Create(new OutboxDispatcherOptions
        {
            EnableAutoLeaseRenewal = true,
            ReclaimTimeout = TimeSpan.FromMilliseconds(90),
            LeaseRenewalInterval = null,
            BatchSize = 0, // clamped to Math.Max(1, 0) = 1
            MaxRetryCount = 5
        });
        var channel = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            defaultPub,
            dispOpts,
            Options.Create(new OutboxRuntimeOptions { IncludeMessageTypeTag = true }),
            new OutboxMetrics(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            clock,
            selector,
            accessor);

        var publishTcs = new TaskCompletionSource<DispatchResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        routedPub.OnPublishRaw = (_, _, _) => publishTcs.Task;

        // Message with future CreatedAt (tests clock-skew clamping >= 0), tenant-only via header, and tracestate header
        var mTenant = new OutboxMessage(
            Guid.NewGuid(), "order.evt", new byte[] { 1 }, "c1", null,
            Encoding.UTF8.GetBytes("""{"x-tenant-id":"hdr-t1","traceparent":"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01","tracestate":"rojo=00f067aa0ba902b7"}"""),
            clock.GetUtcNow().AddMinutes(5), null, null, OutboxMessageStatus.InFlight, 0, null);

        using var loopCts = new CancellationTokenSource();
        var runTask = channel.ProcessMessagesAsync(loopCts.Token);
        await channel.WriteAsync(mTenant, CancellationToken.None);
        await Task.Delay(30);

        // At 40ms (<50ms floor): renewal MUST NOT fire yet; at +15ms (=55ms): renewal MUST fire!
        clock.Advance(TimeSpan.FromMilliseconds(40));
        await Task.Delay(30);
        renewCalls.Should().BeEmpty();

        clock.Advance(TimeSpan.FromMilliseconds(15));
        await Task.Delay(40);
        renewCalls.Should().ContainSingle();

        publishTcs.SetResult(DispatchResult.Ok());
        await Task.Delay(40);

        capturedScopes.Should().ContainSingle(s => s.TenantId == "hdr-t1" && s.CompanyId == null && s.ExecutionPlane == "TENANT");
        queueDurations.Should().Contain(d => d >= 0.0);
        startedDispatchAct?.TraceStateString.Should().Be("rojo=00f067aa0ba902b7");

        // 2. Company-only ("TENANT") + Control-plane ("CONTROL") + cancellation grace token in HandleFailureAsync
        routedPub.OnPublishRaw = (_, _, _) => Task.FromException<DispatchResult>(new InvalidOperationException("transient-err"));

        var mCompany = new OutboxMessage(Guid.NewGuid(), "comp.evt", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow(), null, null, OutboxMessageStatus.InFlight, 0, null)
        {
            CompanyId = "comp-only"
        };
        var mControl = new OutboxMessage(Guid.NewGuid(), "ctrl.evt", new byte[] { 1 }, null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow(), null, null, OutboxMessageStatus.InFlight, 0, null);
        await channel.WriteAsync(mCompany, CancellationToken.None);
        await Task.Delay(30);
        await channel.WriteAsync(mControl, CancellationToken.None);
        await Task.Delay(30);

        capturedScopes.Should().Contain(s => s.CompanyId == "comp-only" && s.ExecutionPlane == "TENANT");
        capturedScopes.Should().Contain(s => s.TenantId == null && s.CompanyId == null && s.ExecutionPlane == "CONTROL");
        failureTags.Should().Contain(t => t.Key == "message_type" && (string?)t.Value == "comp.evt");

        // 3. AutoLeaseRenewal=false must NOT renew leases even when clock advances
        channel.Complete();
        await loopCts.CancelAsync();
        await runTask;

        var channelNoLease = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            defaultPub,
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false, MaxRetryCount = 5 }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            clock);

        var tcsHold = new TaskCompletionSource<DispatchResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        defaultPub.OnPublishRaw = (_, _, _) => tcsHold.Task;

        using var noLeaseCts = new CancellationTokenSource();
        var runNoLease = channelNoLease.ProcessMessagesAsync(noLeaseCts.Token);
        await channelNoLease.WriteAsync(mControl, CancellationToken.None);
        await Task.Delay(30);
        int renewBefore = renewCalls.Count;
        clock.Advance(TimeSpan.FromSeconds(10));
        await Task.Delay(30);
        renewCalls.Count.Should().Be(renewBefore);

        // Cancel loop while message fails -> HandleFailureAsync uses non-canceled 5s grace token
        await noLeaseCts.CancelAsync();
        tcsHold.SetResult(DispatchResult.FailAndRetry(new InvalidOperationException("err")));
        await runNoLease;
        failedCts.Should().Contain(false);
    }

    private sealed class FakePublisher : IBrokerPublisher
    {
        public string BrokerSystemName => "routed";
        public Func<OutboxMessage, OutboxMessageMetadata, DispatchContext, Task<DispatchResult>>? OnPublishRaw { get; set; }
        public ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult(DispatchResult.Ok()) : ValueTask.FromResult(DispatchResult.Ok());
        public ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]) : ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]);
        public async ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context) =>
            OnPublishRaw is not null ? await OnPublishRaw(message, metadata, context).ConfigureAwait(false) : DispatchResult.Ok();
    }

    private sealed class FakeRepository : IOutboxRepository
    {
        public Action<OutboxMessage>? OnInsert { get; set; }
        public Action<ReadOnlyMemory<OutboxMessage>>? OnInsertBatch { get; set; }
        public Action<IReadOnlyList<OutboxMessage>, CancellationToken>? OnRenew { get; set; }
        public Action<CancellationToken>? OnMarkFailed { get; set; }
        public Func<CancellationToken, long>? OnGetPendingCount { get; set; }
        public Func<int, int>? OnPurge { get; set; }

        public ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        {
            OnInsert?.Invoke(record);
            return ValueTask.CompletedTask;
        }

        public ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        {
            OnInsertBatch?.Invoke(records);
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);
        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default) => ValueTask.FromResult<OutboxMessage?>(null);
        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default) => ValueTask.FromResult<OutboxMessage?>(null);
        public ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
        {
            OnMarkFailed?.Invoke(cancellationToken);
            return ValueTask.CompletedTask;
        }

        public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken cancellationToken = default)
        {
            OnRenew?.Invoke(messages, cancellationToken);
            return ValueTask.FromResult(messages.Count);
        }

        public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default) => ValueTask.FromResult(0);
        public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default) => ValueTask.FromResult(OnGetPendingCount?.Invoke(cancellationToken) ?? 0L);
        public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken cancellationToken = default) => ValueTask.FromResult(OnPurge?.Invoke(batchSize) ?? 0);
    }

    private sealed class TestTenantRouter : ITenantBrokerRouter
    {
        public string ResolveDestination(string? tenantId, string defaultDestination, string messageType) => defaultDestination;
    }

    private sealed class TestBrokerStub : IBrokerPublisher
    {
        public string BrokerSystemName => "stub";
        public ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult(DispatchResult.Ok()) : ValueTask.FromResult(DispatchResult.Ok());
        public ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]) : ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]);
        public ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context) => ValueTask.FromResult(DispatchResult.Ok());
    }

    private sealed class ReentrantSerializer(Action<int> onSerialize) : IOutboxSerializer
    {
        private int _depth;
        public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) => "{}"u8.ToArray();
        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> destination)
        {
            onSerialize(_depth++);
            destination.Write("{}"u8);
        }
        public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data) => default!;
    }

    [System.Text.Json.Serialization.JsonSerializable(typeof(PayloadItem))]
    private sealed partial class TestOutboxJsonContext : System.Text.Json.Serialization.JsonSerializerContext
    {
    }
}
