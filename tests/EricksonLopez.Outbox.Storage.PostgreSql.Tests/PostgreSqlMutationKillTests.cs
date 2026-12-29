// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Pipeline;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using NpgsqlTypes;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

[Trait("Category", "Unit")]
public sealed class PostgreSqlMutationKillTests
{
    private sealed class TestTxContext(object? connection, object? transaction) : IOutboxTransactionContext
    {
        public object Connection { get; } = connection!;
        public object Transaction { get; } = transaction!;
    }

    private sealed class TestOptionsMonitor(OutboxRuntimeOptions value) : IOptionsMonitor<OutboxRuntimeOptions>
    {
        public OutboxRuntimeOptions CurrentValue => value;
        public OutboxRuntimeOptions Get(string? name) => value;
        public IDisposable? OnChange(Action<OutboxRuntimeOptions, string?> listener) => null;
    }

    private sealed class TrackingDisposable : IDisposable
    {
        public bool Disposed { get; private set; }
        public void Dispose() => Disposed = true;
    }

    private static OutboxMessage CreateMsg(
        Guid? id = null,
        string? tenantId = null,
        string? companyId = null,
        string? corr = "c",
        string? caus = "k",
        byte[]? headers = null,
        DateTimeOffset? deliverAt = null,
        long fence = 2,
        OutboxMessageStatus status = OutboxMessageStatus.Pending) =>
        new(
            id ?? Guid.NewGuid(),
            "order.evt",
            "{\"ok\":true}"u8.ToArray(),
            corr,
            caus,
            headers ?? "{\"h\":1}"u8.ToArray(),
            new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero),
            null,
            deliverAt,
            status,
            1,
            null)
        {
            TenantId = tenantId,
            CompanyId = companyId,
            FencingToken = fence
        };

    [Fact]
    public void PostgreSqlStorageOptions_DefaultsAndConfigureRlsLockedBySchema_SetAllExpectedProperties()
    {
        var opts = new PostgreSqlStorageOptions();
        opts.CompanyColumnIsUuid.Should().BeTrue();
        opts.EnableTenantColumn.Should().BeFalse();
        opts.LockOwnerColumnName.Should().Be("owner_id");
        opts.LockOwnerColumnIsText.Should().BeFalse();

        var returned = opts.ConfigureRlsLockedBySchema("claim_fn", "complete_fn", "fail_fn");
        returned.Should().BeSameAs(opts);
        opts.EnableTenantColumn.Should().BeTrue();
        opts.TenantColumnName.Should().Be("company_id");
        opts.TenantColumnIsUuid.Should().BeTrue();
        opts.TenantInsertFallbackSqlFunction.Should().Be("core.current_company_id()");
        opts.LockOwnerColumnName.Should().Be("locked_by");
        opts.LockOwnerColumnIsText.Should().BeTrue();
        opts.LeaseExpirationColumnName.Should().Be("locked_until");
        opts.ClaimPendingFunctionName.Should().Be("claim_fn");
        opts.CompleteMessageFunctionName.Should().Be("complete_fn");
        opts.FailMessageFunctionName.Should().Be("fail_fn");
    }

    [Fact]
    public void PostgreSqlOutboxSetup_AllSetupExtensionsAndGuards_RegisterExpectedServices()
    {
        Action nullDsOpts = () => ((OutboxOptions)null!).UsePostgreSql(_ => NpgsqlDataSource.Create("Host=localhost;Database=t"));
        nullDsOpts.Should().Throw<ArgumentNullException>();
        Action nullConnOpts = () => ((OutboxOptions)null!).UsePostgreSql("Host=localhost;Database=t");
        nullConnOpts.Should().Throw<ArgumentNullException>();
        Action nullSessionOpts = () => ((OutboxOptions)null!).UsePostgreSqlSessionContext();
        nullSessionOpts.Should().Throw<ArgumentNullException>();
        Action nullNotifOpts = () => ((OutboxOptions)null!).UsePostgreSqlNotifications();
        nullNotifOpts.Should().Throw<ArgumentNullException>();
        Action nullRlsOpts = () => ((OutboxOptions)null!).UseRlsAwarePostgreSql("Host=localhost;Database=t");
        nullRlsOpts.Should().Throw<ArgumentNullException>();

        var sc1 = new ServiceCollection();
        sc1.AddLogging();
        Action badRlsConn = () => sc1.AddOutbox(o => o.UseRlsAwarePostgreSql(" "));
        badRlsConn.Should().Throw<ArgumentException>();
        Action badPgConn = () => sc1.AddOutbox(o => o.UsePostgreSql(" "));
        badPgConn.Should().Throw<ArgumentException>();
        Action nullDsFactory = () => sc1.AddOutbox(o => o.UsePostgreSql((Func<IServiceProvider, NpgsqlDataSource>)null!));
        nullDsFactory.Should().Throw<ArgumentNullException>();

        sc1.AddOutbox(o => o
            .UsePostgreSql("Host=localhost;Database=test_pg")
            .UsePostgreSqlSessionContext(s => s.SessionContextIsLocal = false)
            .UsePostgreSqlNotifications());

        using var sp1 = sc1.BuildServiceProvider();
        sp1.GetRequiredService<IOptions<PostgreSqlStorageOptions>>().Value.SessionContextIsLocal.Should().BeFalse();
        sp1.GetRequiredService<IOutboxRepository>().Should().BeOfType<PostgreSqlOutboxRepository>();
        sp1.GetRequiredService<PostgreSqlOutboxRepository>().Should().NotBeNull();
        sp1.GetRequiredService<IPostgreSqlDeadLetterRepository>().Should().BeOfType<PostgreSqlDeadLetterRepository>();
        sp1.GetRequiredService<IPostgreSqlSessionContext>().Should().BeOfType<PostgreSqlSessionContext>();
        sp1.GetServices<IOutboxMiddleware>().Should().ContainSingle(m => m is PostgreSqlSessionContextMiddleware);
        sp1.GetServices<IHostedService>().Should().Contain(h => h is PostgreSqlVersionValidator);
        sp1.GetServices<IHostedService>().Should().Contain(h => h is PostgresNotificationListener);

        var sc2 = new ServiceCollection();
        sc2.AddLogging();
        sc2.AddOutbox(o => o.UseRlsAwarePostgreSql("Host=localhost;Database=rls_pg", s => s.MaxInsertBatchChunkSize = 321));
        using var sp2 = sc2.BuildServiceProvider();
        var rlsOpts = sp2.GetRequiredService<IOptions<PostgreSqlStorageOptions>>().Value;
        rlsOpts.EnableTenantColumn.Should().BeTrue();
        rlsOpts.TenantColumnName.Should().Be("tenant_id");
        rlsOpts.TenantColumnIsUuid.Should().BeTrue();
        rlsOpts.EnableCompanyColumn.Should().BeTrue();
        rlsOpts.CompanyColumnName.Should().Be("company_id");
        rlsOpts.CompanyColumnIsUuid.Should().BeTrue();
        rlsOpts.MaxInsertBatchChunkSize.Should().Be(321);
        var rlsStorage = sp2.GetRequiredService<RlsAwarePostgreSqlOutboxStorage>();
        sp2.GetRequiredService<IOutboxRepository>().Should().BeSameAs(rlsStorage);
    }

    [Fact]
    public async Task PostgreSqlSessionContextMiddleware_GuardsPropagationPrecedenceAndCallbacks_BehaveAsContracted()
    {
        var sessionCtx = Substitute.For<IPostgreSqlSessionContext>();
        var accessor = new AmbientOutboxDispatchContextAccessor();

        Action nullSess = () => _ = new PostgreSqlSessionContextMiddleware(null!, Options.Create(new PostgreSqlStorageOptions()), NullLogger<PostgreSqlSessionContextMiddleware>.Instance);
        nullSess.Should().Throw<ArgumentNullException>();
        Action nullLog = () => _ = new PostgreSqlSessionContextMiddleware(sessionCtx, Options.Create(new PostgreSqlStorageOptions()), null!);
        nullLog.Should().Throw<ArgumentNullException>();

        var defaultMw = new PostgreSqlSessionContextMiddleware(sessionCtx, null!, NullLogger<PostgreSqlSessionContextMiddleware>.Instance, accessor);
        await Assert.ThrowsAsync<ArgumentNullException>(() => defaultMw.InvokeAsync(null!, default, (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()), CancellationToken.None).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => defaultMw.InvokeAsync(CreateMsg(), default, null!, CancellationToken.None).AsTask());
        Action nullResolve = () => _ = PostgreSqlSessionContextMiddleware.ResolveDispatchContext(null!, default);
        nullResolve.Should().Throw<ArgumentNullException>();

        // Propagation disabled -> bypasses callback, ambient scope, and SetSessionContextAsync
        var callbackCount = 0;
        var disabledMw = new PostgreSqlSessionContextMiddleware(
            sessionCtx,
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableSessionContextPropagation = false,
                PerMessageDispatchScopeCallback = (_, _, _, _) => { callbackCount++; return ValueTask.FromResult<IDisposable?>(null); }
            }),
            NullLogger<PostgreSqlSessionContextMiddleware>.Instance,
            accessor);

        var msgDirect = CreateMsg(tenantId: "t-msg", companyId: "c-msg");
        OutboxDispatchTenantContext? insideDisabled = null;
        var resDisabled = await disabledMw.InvokeAsync(msgDirect, default, (_, _, _) =>
        {
            insideDisabled = accessor.Current;
            return ValueTask.FromResult(DispatchResult.Ok());
        }, CancellationToken.None);
        resDisabled.Success.Should().BeTrue();
        callbackCount.Should().Be(0);
        insideDisabled.Should().BeNull();
        sessionCtx.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(IPostgreSqlSessionContext.SetSessionContextAsync)).Should().BeEmpty();

        // Local = false -> calls SetSessionContextAsync, invokes & disposes callback even on throw
        var tracker1 = new TrackingDisposable();
        var tracker2 = new TrackingDisposable();
        var trackers = new Queue<TrackingDisposable>([tracker1, tracker2]);
        OutboxDispatchTenantContext? seenContext = null;
        var nonLocalMw = new PostgreSqlSessionContextMiddleware(
            sessionCtx,
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableSessionContextPropagation = true,
                SessionContextIsLocal = false,
                PerMessageDispatchScopeCallback = (_, _, _, _) => ValueTask.FromResult<IDisposable?>(trackers.Dequeue())
            }),
            NullLogger<PostgreSqlSessionContextMiddleware>.Instance,
            accessor);

        var metaHeaders = new MetadataEntry[]
        {
            new("X-Tenant-Id", "t-hdr"),
            new("App.Current_Company_Id", "c-hdr")
        };
        var metadataHdr = new OutboxMessageMetadata(null, null, null, null, null, metaHeaders);
        var msgNoProps = CreateMsg(tenantId: "  ", companyId: "");
        await nonLocalMw.InvokeAsync(msgNoProps, metadataHdr, (_, _, _) =>
        {
            seenContext = accessor.Current;
            return ValueTask.FromResult(DispatchResult.Ok());
        }, CancellationToken.None);
        seenContext.Should().Be(new OutboxDispatchTenantContext("t-hdr", "c-hdr", "TENANT"));
        accessor.Current.Should().BeNull();
        tracker1.Disposed.Should().BeTrue();
        await sessionCtx.Received(1).SetSessionContextAsync("c-hdr", false, CancellationToken.None);

        // Tenant-only fallback when CompanyId is null -> SetSessionContextAsync uses TenantId
        var msgTenantOnly = CreateMsg(tenantId: "t-only", companyId: null);
        await nonLocalMw.InvokeAsync(msgTenantOnly, default, (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()), CancellationToken.None);
        await sessionCtx.Received(1).SetSessionContextAsync("t-only", false, CancellationToken.None);
        tracker2.Disposed.Should().BeTrue();

        // SetSessionContextAsync failure rethrows and still disposes scope
        var tracker3 = new TrackingDisposable();
        trackers.Enqueue(tracker3);
#pragma warning disable CA2012
        sessionCtx.SetSessionContextAsync("fail-c", false, CancellationToken.None)
            .Returns(_ => ValueTask.FromException(new InvalidOperationException("guc failed")));
#pragma warning restore CA2012
        await Assert.ThrowsAsync<InvalidOperationException>(() => nonLocalMw.InvokeAsync(
            CreateMsg(companyId: "fail-c"),
            default,
            (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()),
            CancellationToken.None).AsTask());
        tracker3.Disposed.Should().BeTrue();

        // Local = true -> does NOT call SetSessionContextAsync
        sessionCtx.ClearReceivedCalls();
        var localMw = new PostgreSqlSessionContextMiddleware(
            sessionCtx,
            Options.Create(new PostgreSqlStorageOptions { SessionContextIsLocal = true }),
            NullLogger<PostgreSqlSessionContextMiddleware>.Instance,
            accessor);
        await localMw.InvokeAsync(msgDirect, default, (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()), CancellationToken.None);
        sessionCtx.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(IPostgreSqlSessionContext.SetSessionContextAsync)).Should().BeEmpty();

        // ResolveDispatchContext matrix
        PostgreSqlSessionContextMiddleware.ResolveDispatchContext(CreateMsg(), default)
            .Should().Be(new OutboxDispatchTenantContext(null, null, "CONTROL"));

        PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            CreateMsg(),
            new OutboxMessageMetadata(null, null, null, "t-m", "c-m", ReadOnlyMemory<MetadataEntry>.Empty))
            .Should().Be(new OutboxDispatchTenantContext("t-m", "c-m", "TENANT"));

        PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            CreateMsg(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("tenant-id", "t2"), new("company-id", "c2") }))
            .Should().Be(new OutboxDispatchTenantContext("t2", "c2", "TENANT"));

        PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            CreateMsg(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("companyid", "c3"), new("x-company-id", "ignored") }))
            .Should().Be(new OutboxDispatchTenantContext(null, "c3", "TENANT"));

        PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            CreateMsg(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("x-company-id", "c4") }))
            .Should().Be(new OutboxDispatchTenantContext(null, "c4", "TENANT"));
    }

    [Fact]
    public async Task PostgreSqlSessionContextAndNotifications_GuardsAndExecution_BehaveAsContracted()
    {
        Action nullDs = () => _ = new PostgreSqlSessionContext((NpgsqlDataSource)null!);
        nullDs.Should().Throw<ArgumentNullException>();

        Action badMainSetting = () => _ = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { SessionContextSettingName = "bad;name" }));
        badMainSetting.Should().Throw<ArgumentException>().WithMessage("*Session context setting name*");

        Action badPlaneSetting = () => _ = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { PlaneSessionSettingName = "bad;plane" }));
        badPlaneSetting.Should().Throw<ArgumentException>().WithMessage("*Plane session context setting name*");

        Action badExtraSetting = () => _ = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { AdditionalSessionContextSettingNames = ["ok.name", "bad extra!"] }));
        badExtraSetting.Should().Throw<ArgumentException>().WithMessage("*Additional session context setting name*");

        var noDsCtx = new PostgreSqlSessionContext();
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsCtx.SetSessionContextAsync((NpgsqlConnection)null!, "t").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => noDsCtx.SetSessionContextAsync(new NpgsqlConnection(), " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => noDsCtx.SetSessionContextAsync(" ").AsTask());
        (await Assert.ThrowsAsync<InvalidOperationException>(() => noDsCtx.SetSessionContextAsync("t1").AsTask())).Message.Should().Contain("NpgsqlDataSource");
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsCtx.ApplyDispatchContextAsync(null!, (NpgsqlTransaction)null!, default).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsCtx.ResetSessionContextAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsCtx.ApplyTenantSessionContextAsync((NpgsqlConnection)null!, "t").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => noDsCtx.ApplyTenantSessionContextAsync((IDbConnection)null!, "t").AsTask());

        using var ds = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=x;Timeout=1");
        var dsCtx = new PostgreSqlSessionContext(ds, Options.Create(new PostgreSqlStorageOptions { SessionContextIsLocal = true }));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => dsCtx.SetSessionContextAsync("t1").AsTask())).Message.Should().Contain("Transaction-local");

        var conn = new FakeStorageDbConnection(ConnectionState.Open);
        var tx = new FakeStorageDbTransaction(conn);
        var multiCtx = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.current_company_id",
            AdditionalSessionContextSettingNames = ["app.current_company_id", "app.extra_tenant", "app.extra_two"],
            SessionContextIsLocal = true
        }));

        (await Assert.ThrowsAsync<InvalidOperationException>(() => multiCtx.ApplyTenantSessionContextAsync((IDbConnection)conn, "t1", isLocal: true, transaction: null).AsTask()))
            .Message.Should().Contain("active database transaction");

        await multiCtx.ApplyTenantSessionContextAsync((IDbConnection)conn, "t-99", transaction: tx);
        conn.ExecutedCommands.Should().HaveCount(3); // primary + extra_tenant + extra_two (skips duplicate & blank)
        conn.ExecutedCommands[0].CommandText.Should().Be("SELECT set_config(@SettingName, @TenantId, @IsLocal);");
        conn.ExecutedCommands[0].Transaction.Should().BeSameAs(tx);
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "SettingName" && Equals(p.Value, "app.current_company_id"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, "t-99"));
        conn.ExecutedCommands[0].Parameters.Should().Contain(p => p.Name == "IsLocal" && Equals(p.Value, true));
        conn.ExecutedCommands[1].Parameters.Should().Contain(p => p.Name == "SettingName" && Equals(p.Value, "app.extra_tenant"));
        conn.ExecutedCommands[2].Parameters.Should().Contain(p => p.Name == "SettingName" && Equals(p.Value, "app.extra_two"));

        // Reset whitespace tenantId -> string.Empty with isLocal: false and null transaction
        await multiCtx.ApplyTenantSessionContextAsync((IDbConnection)conn, "  ", isLocal: false, transaction: null);
        conn.ExecutedCommands[^3].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, string.Empty));
        conn.ExecutedCommands[^3].Parameters.Should().Contain(p => p.Name == "IsLocal" && Equals(p.Value, false));

        // PostgreSqlOutboxRepository static helper with null options
        await PostgreSqlOutboxRepository.ApplyTenantSessionContextAsync(conn, "t-static", isLocal: false, transaction: null, options: null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "SettingName" && Equals(p.Value, "app.current_tenant"));

        // PostgresNotificationListener guards and idle/canceled execution
        var time = new FakeTimeProvider();
        Action n1 = () => _ = new PostgresNotificationListener(null!, NullLogger<PostgresNotificationListener>.Instance, time);
        n1.Should().Throw<ArgumentNullException>();
        Action n2 = () => _ = new PostgresNotificationListener(ds, null!, time);
        n2.Should().Throw<ArgumentNullException>();
        Action n3 = () => _ = new PostgresNotificationListener(ds, NullLogger<PostgresNotificationListener>.Instance, null!);
        n3.Should().Throw<ArgumentNullException>();

        using var idleListener = new PostgresNotificationListener(ds, NullLogger<PostgresNotificationListener>.Instance, time);
        await idleListener.StartAsync(CancellationToken.None);
        await idleListener.StopAsync(CancellationToken.None);

        var wakeup = Substitute.For<IPollerWakeup>();
        using var activeListener = new PostgresNotificationListener(ds, NullLogger<PostgresNotificationListener>.Instance, time, wakeup);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await activeListener.StartAsync(cts.Token);
        await activeListener.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task RlsDdlAndVersionValidator_AllBranchesAndGuards_BehaveAsContracted()
    {
        Action badSchema = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(schema: "bad-s");
        badSchema.Should().Throw<ArgumentException>().WithMessage("*Invalid SQL identifier*");
        Action badTable = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(table: "bad-t");
        badTable.Should().Throw<ArgumentException>();
        Action badOwner = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(lockOwnerColumn: "bad-o");
        badOwner.Should().Throw<ArgumentException>();
        Action badLease = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(leaseExpirationColumn: "bad-l");
        badLease.Should().Throw<ArgumentException>();
        Action badTenant = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(tenantColumn: "bad-tn");
        badTenant.Should().Throw<ArgumentException>();
        Action badRole = () => _ = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(workerRole: "bad role");
        badRole.Should().Throw<ArgumentException>();

        var sqlNoRole = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql("s1", "t1", "lo", "le", "tc", workerRole: null, deleteOnDispatch: false);
        sqlNoRole.Should().Contain("p_delete_on_dispatch BOOLEAN DEFAULT FALSE");
        sqlNoRole.Should().Contain("REVOKE ALL ON FUNCTION \"s1\".claim_pending_messages");
        sqlNoRole.Should().NotContain("GRANT EXECUTE");

        var sqlWithRole = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql("s1", "t1", "lo", "le", "tc", workerRole: "app_user", deleteOnDispatch: true);
        sqlWithRole.Should().Contain("p_delete_on_dispatch BOOLEAN DEFAULT TRUE");
        sqlWithRole.Should().Contain("GRANT EXECUTE ON FUNCTION \"s1\".claim_pending_messages(VARCHAR, INT, INT) TO \"app_user\";");
        sqlWithRole.Should().Contain("GRANT EXECUTE ON FUNCTION \"s1\".complete_outbox_message(UUID, VARCHAR, BOOLEAN, BIGINT) TO \"app_user\";");
        sqlWithRole.Should().Contain("GRANT EXECUTE ON FUNCTION \"s1\".fail_outbox_message(UUID, VARCHAR, TEXT, BOOLEAN, INT, BIGINT) TO \"app_user\";");
        sqlWithRole.Should().Contain("GRANT EXECUTE ON FUNCTION \"s1\".reclaim_stale_messages(INT, INT, INT, INT) TO \"app_user\";");
        sqlWithRole.Should().Contain("GRANT EXECUTE ON FUNCTION \"s1\".get_pending_count() TO \"app_user\";");

        // PostgreSqlVersionValidator
        Action nullDs = () => _ = new PostgreSqlVersionValidator(null!, NullLogger<PostgreSqlVersionValidator>.Instance);
        nullDs.Should().Throw<ArgumentNullException>();
        Action nullFactory = () => _ = PostgreSqlVersionValidator.CreateForTesting(null!, NullLogger<PostgreSqlVersionValidator>.Instance);
        nullFactory.Should().Throw<ArgumentNullException>();
        using var ds = NpgsqlDataSource.Create("Host=127.0.0.1;Database=v");
        Action nullLog = () => _ = new PostgreSqlVersionValidator(ds, null!);
        nullLog.Should().Throw<ArgumentNullException>();

        var closedConn = new FakeStorageDbConnection(ConnectionState.Closed) { OnExecuteScalar = _ => 150000 };
        var valClosed = PostgreSqlVersionValidator.CreateForTesting(() => closedConn, NullLogger<PostgreSqlVersionValidator>.Instance);
        await valClosed.StartAsync(CancellationToken.None);
        closedConn.OpenAsyncCount.Should().Be(1);
        closedConn.ExecutedCommands.Should().ContainSingle(c => c.CommandText == "SHOW server_version_num;");
        await valClosed.StopAsync(CancellationToken.None);

        var openConn14 = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteScalar = _ => 149999 };
        var valOld = PostgreSqlVersionValidator.CreateForTesting(() => openConn14, NullLogger<PostgreSqlVersionValidator>.Instance);
        var notSup = await Assert.ThrowsAsync<NotSupportedException>(() => valOld.StartAsync(CancellationToken.None));
        notSup.Message.Should().Contain("PostgreSQL 15 or higher").And.Contain("149999");
        openConn14.OpenAsyncCount.Should().Be(0);

        var throwingConn = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteScalar = _ => throw new InvalidOperationException("down") };
        var valDown = PostgreSqlVersionValidator.CreateForTesting(() => throwingConn, NullLogger<PostgreSqlVersionValidator>.Instance);
        await valDown.StartAsync(CancellationToken.None);
    }

    [Fact]
    public async Task PostgreSqlDeadLetterAndRlsStorage_GuardsSqlPayloadsAndDelegation_KillMutants()
    {
        var opts = new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "", TableName = "orders" });
        Action nullDsDlq = () => _ = new PostgreSqlDeadLetterRepository((NpgsqlDataSource)null!, opts, null);
        nullDsDlq.Should().Throw<ArgumentNullException>();
        Action nullFactoryDlq = () => _ = PostgreSqlDeadLetterRepository.CreateForTesting(null!, opts);
        nullFactoryDlq.Should().Throw<ArgumentNullException>();
        Action nullOptsDlq = () => _ = PostgreSqlDeadLetterRepository.CreateForTesting(() => new FakeStorageDbConnection(), null!);
        nullOptsDlq.Should().Throw<ArgumentNullException>();
        Action badSchemaDlq = () => _ = PostgreSqlDeadLetterRepository.CreateForTesting(() => new FakeStorageDbConnection(), new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "bad-s", TableName = "orders" }));
        badSchemaDlq.Should().Throw<ArgumentException>().WithMessage("*Schema name*");
        Action badTableDlq = () => _ = PostgreSqlDeadLetterRepository.CreateForTesting(() => new FakeStorageDbConnection(), new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "s", TableName = "bad-t" }));
        badTableDlq.Should().Throw<ArgumentException>().WithMessage("*Table name*");

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var now = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var dlqId = Guid.NewGuid();
        var origId = Guid.NewGuid();

        using var dlqDs = NpgsqlDataSource.Create("Host=127.0.0.1;Database=dlq");
        var pubDlq = new PostgreSqlDeadLetterRepository(dlqDs, opts, null);
        var dlqMsg = new DeadLetterMessage(dlqId, origId, "OrderEvt", "{\"a\":1}"u8.ToArray(), null, null, Array.Empty<byte>(), now, now, 4, null!, null);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.InsertAsync(dlqMsg, new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.InsertAsync(dlqMsg, new TestTxContext(null, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.MoveToDeadLetterAsync(origId, "r", null, 1, new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubDlq.MoveToDeadLetterAsync(origId, "r", null, 1, new TestTxContext(null, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");

        // Binary payload vs jsonb payload + empty vs non-empty headers + GetAsync null/non-null columns
        var binDlq = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, opts, Options.Create(new PostgreSqlStorageOptions { UseBinaryPayload = true }));
        var jsonDlq = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, opts, Options.Create(new PostgreSqlStorageOptions { UseBinaryPayload = false }));

        int dispBefore = conn.DisposeAsyncCount;
        await binDlq.InsertAsync(dlqMsg);
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var binCmd = conn.ExecutedCommands[^1];
        binCmd.CommandText.Should().Contain("INSERT INTO \"public\".\"orders_dead_letters\"");
        ((NpgsqlParameter)binCmd.RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Bytea);
        ((NpgsqlParameter)binCmd.RawParameters!.Single(p => p.ParameterName == "HeadersJson")).Value.Should().BeEquivalentTo("{}"u8.ToArray());
        binCmd.Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Unknown"));

        var dlqMsg2 = new DeadLetterMessage(Guid.NewGuid(), Guid.NewGuid(), "Evt2", "{}"u8.ToArray(), "c2", "k2", "{\"h\":9}"u8.ToArray(), now, now, 2, "Custom", "err2");
        await jsonDlq.InsertAsync(dlqMsg2, new TestTxContext(conn, tx));
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        var jsonCmd = conn.ExecutedCommands[^1];
        ((NpgsqlParameter)jsonCmd.RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Jsonb);
        ((NpgsqlParameter)jsonCmd.RawParameters!.Single(p => p.ParameterName == "HeadersJson")).Value.Should().BeEquivalentTo("{\"h\":9}"u8.ToArray());

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [dlqId, origId, "T1", new byte[] { 1 }, null, null, null, now, now, 1, "R1", null],
            [Guid.NewGuid(), Guid.NewGuid(), "T2", null, "c-val", "k-val", new byte[] { 2 }, now, now, 2, "R2", "err-val"]
        ], []);
        var gotDlq = await binDlq.GetAsync(5, null);
        gotDlq.Should().HaveCount(2);
        gotDlq[0].Payload.ToArray().Should().Equal([1]);
        gotDlq[0].CorrelationId.Should().BeNull();
        gotDlq[0].CausationId.Should().BeNull();
        gotDlq[0].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        gotDlq[0].LastError.Should().BeNull();
        gotDlq[1].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        gotDlq[1].CorrelationId.Should().Be("c-val");
        gotDlq[1].CausationId.Should().Be("k-val");
        gotDlq[1].Headers.ToArray().Should().Equal([2]);
        gotDlq[1].LastError.Should().Be("err-val");

        // RlsAwarePostgreSqlOutboxStorage validation, SQL generation, and execution
        Action rlsNullDs = () => _ = new RlsAwarePostgreSqlOutboxStorage(null!);
        rlsNullDs.Should().Throw<ArgumentNullException>();
        Action rlsNullFactory = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(null!);
        rlsNullFactory.Should().Throw<ArgumentNullException>();
        Action rlsBadChunk = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { MaxInsertBatchChunkSize = 0 }));
        rlsBadChunk.Should().Throw<ArgumentOutOfRangeException>().WithMessage("*MaxInsertBatchChunkSize*");
        Action rlsBadGuc = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { PlaneSessionSettingName = "bad;guc" }));
        rlsBadGuc.Should().Throw<ArgumentException>().WithMessage("*GUC*");
        Action rlsBadFb = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { CompanyInsertFallbackSqlFunction = "DROP X" }));
        rlsBadFb.Should().Throw<ArgumentException>().WithMessage("*fallback*");
        Action rlsBadDdlId = () => _ = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl(schema: "bad-s");
        rlsBadDdlId.Should().Throw<ArgumentException>();

        var rlsDdl = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl("erp", "events", "t_col", "c_col");
        rlsDdl.Should().Contain("CREATE TABLE IF NOT EXISTS \"erp\".\"events\"")
            .And.Contain("FORCE ROW LEVEL SECURITY")
            .And.Contain("events_tenant_access")
            .And.Contain("events_multiplane_rls");

        var pubRls = new RlsAwarePostgreSqlOutboxStorage(dlqDs);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertAsync(CreateMsg(), new TestTxContext(conn, tx)).AsTask()))
            .Message.Should().Contain("NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, tx)).AsTask()))
            .Message.Should().Contain("NpgsqlConnection");

        var rlsDefaultOpts = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn);
        rlsDefaultOpts.WorkerPlaneInitSql.Should().Contain("app.current_plane").And.Contain("app.current_company_id");
        rlsDefaultOpts.DualScopeInsertSql.Should().Contain("\"tenant_id\"").And.Contain("\"company_id\"");

        var rlsNoFallback = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "s", TableName = "tbl" }),
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = true,
                TenantColumnName = "tcol",
                TenantColumnIsUuid = false,
                EnableCompanyColumn = true,
                CompanyColumnName = "ccol",
                CompanyColumnIsUuid = false,
                UseBinaryPayload = true,
                MaxInsertBatchChunkSize = 2
            }));
        rlsNoFallback.MaxBatchChunkSize.Should().Be(2);
        rlsNoFallback.DualScopeInsertSql.Should().Contain("VALUES (@Id, @Type, @Payload, @CorrelationId, @CausationId, @Headers, @CreatedAt, @DeliverAt, @State, @TenantId, @CompanyId)");

        await Assert.ThrowsAsync<ArgumentNullException>(() => rlsNoFallback.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => rlsNoFallback.InsertAsync(CreateMsg(), null!).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => rlsNoFallback.InsertBatchAsync(new[] { CreateMsg() }, null!).AsTask());
        var otherConn = new FakeStorageDbConnection(ConnectionState.Open);
        var otherTx = new FakeStorageDbTransaction(otherConn);
        await Assert.ThrowsAsync<InvalidOperationException>(() => rlsNoFallback.InsertAsync(CreateMsg(), new TestTxContext(conn, otherTx)).AsTask());

        using var canceled = new CancellationTokenSource();
        await canceled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => rlsNoFallback.InsertBatchAsync(new[] { CreateMsg() }, new TestTxContext(conn, tx), canceled.Token).AsTask());

        var mScoped = CreateMsg(tenantId: "t-str", companyId: "c-str", corr: null, caus: null, headers: Array.Empty<byte>(), deliverAt: now, status: (OutboxMessageStatus)3);
        await rlsNoFallback.InsertBatchAsync(new[] { mScoped, mScoped, mScoped }, new TestTxContext(conn, tx));
        var dualCmd = conn.ExecutedCommands[^1];
        ((NpgsqlParameter)dualCmd.RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Bytea);
        dualCmd.Parameters.Should().Contain(p => p.Name == "Headers" && Equals(p.Value, DBNull.Value));
        dualCmd.Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, "t-str"));
        dualCmd.Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, "c-str"));
        dualCmd.Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 3));

        // UUID tenant/company fallback to TenantId + Guid.Empty rejected
        var rlsUuid = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            null,
            Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnIsUuid = true, EnableCompanyColumn = true, CompanyColumnIsUuid = true, UseBinaryPayload = false }));
        await rlsUuid.InsertAsync(CreateMsg(tenantId: Guid.Empty.ToString("D"), companyId: null), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, DBNull.Value));

        var gTenant = Guid.NewGuid();
        await rlsUuid.InsertAsync(CreateMsg(tenantId: gTenant.ToString("D"), companyId: null), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, gTenant));
    }

    [Fact]
    public async Task PostgreSqlOutboxRepository_AllSqlVariantsParametersPooledListAndGuards_KillMutants()
    {
        using var ds = NpgsqlDataSource.Create("Host=127.0.0.1;Database=repo");
        Action nullDs = () => _ = new PostgreSqlOutboxRepository((NpgsqlDataSource)null!);
        nullDs.Should().Throw<ArgumentNullException>();
        Action nullFactory = () => _ = PostgreSqlOutboxRepository.CreateForTesting(null!);
        nullFactory.Should().Throw<ArgumentNullException>();

        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);

        Action badSchema = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { SchemaName = "bad!" }));
        badSchema.Should().Throw<ArgumentException>().WithMessage("*Schema name*");
        Action badTable = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { TableName = "bad!" }));
        badTable.Should().Throw<ArgumentException>().WithMessage("*Table name*");
        Action badTenantCol = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = " " }));
        badTenantCol.Should().Throw<ArgumentException>().WithMessage("*Tenant column name*");
        Action badLockOwner = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { LockOwnerColumnName = " " }));
        badLockOwner.Should().Throw<ArgumentException>().WithMessage("*Lock owner column name*");
        Action badLeaseCol = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = "bad!" }));
        badLeaseCol.Should().Throw<ArgumentException>().WithMessage("*Lease expiration column name*");
        Action badTenantFb = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { TenantInsertFallbackSqlFunction = "bad()" + "!" }));
        badTenantFb.Should().Throw<ArgumentException>().WithMessage("*Tenant insert fallback*");
        Action badCompFb = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { CompanyInsertFallbackSqlFunction = "bad!" }));
        badCompFb.Should().Throw<ArgumentException>().WithMessage("*Company insert fallback*");
        Action badFnDot = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "a.bad!" }));
        badFnDot.Should().Throw<ArgumentException>().WithMessage("*Schema-qualified*");

        // Public repo Transaction validation (allowAbstractDbTypes = false)
        var pubRepo = new PostgreSqlOutboxRepository(ds);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertAsync(CreateMsg(), null!).AsTask())).Message.Should().Contain("Active database transaction");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertAsync(CreateMsg(), new TestTxContext(null, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRepo.InsertAsync(CreateMsg(), new TestTxContext(conn, tx)).AsTask())).Message.Should().Contain("NpgsqlConnection");

        // Null factory return check
        var nullReturningRepo = PostgreSqlOutboxRepository.CreateForTesting(() => null!);
        (await Assert.ThrowsAsync<InvalidOperationException>(() => nullReturningRepo.GetPendingCountAsync().AsTask())).Message.Should().Contain("returned null");

        // Variant 1: Binary payload, no tenant column, UseSkipLocked=false, LeaseExpirationColumnName="locked_until", LockOwnerColumnIsText=false (Guid owner), LeaseDuration <= 0 -> clamped 1
        var ownerGuid = Guid.NewGuid();
        var repoNoTenant = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "core", TableName = "outbox", InstanceId = ownerGuid.ToString("D"), DeleteOnDispatch = false, MaxMessageAge = TimeSpan.Zero, ReclaimBatchLimit = 12, MaxRetryCount = 9, MaxBackoffSeconds = 45, LargeTableThreshold = 100 }),
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = false,
                UseBinaryPayload = true,
                UseSkipLocked = false,
                LockOwnerColumnName = "owner_id",
                LockOwnerColumnIsText = false,
                LeaseExpirationColumnName = "locked_until",
                LeaseDuration = TimeSpan.Zero
            }));

        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.InsertAsync(null!, new TestTxContext(conn, tx)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoNoTenant.InsertAsync(CreateMsg(), new TestTxContext(conn, null)).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoNoTenant.InsertAsync(CreateMsg(), new TestTxContext(conn, otherTx)).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.InsertBulkAsync([CreateMsg()], null!));

        var emptyObjBytes = "{}"u8.ToArray();
        var mEmpty = CreateMsg(headers: Array.Empty<byte>(), deliverAt: null);
        await repoNoTenant.InsertAsync(mEmpty, new TestTxContext(conn, tx));
        var insCmd = conn.ExecutedCommands[^1];
        insCmd.CommandText.Should().NotContain("\"company_id\"").And.Contain("ON CONFLICT DO NOTHING;").And.NotContain("Stryker was here!");
        ((NpgsqlParameter)insCmd.RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Bytea);
        insCmd.Parameters.Should().Contain(p => p.Name == "HeadersJson" && ((byte[])p.Value!).SequenceEqual(emptyObjBytes));
        insCmd.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, DBNull.Value));

        await repoNoTenant.InsertBatchAsync(new[] { mEmpty }, new TestTxContext(conn, tx));
        var batchBinCmd = conn.ExecutedCommands[^1];
        batchBinCmd.CommandText.Should().Contain("@Payloads::bytea[]").And.NotContain("@TenantIds").And.NotContain("\"company_id\"").And.NotContain("Stryker was here!");
        ((NpgsqlParameter)batchBinCmd.RawParameters!.Single(p => p.ParameterName == "Payloads")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Bytea);

        // FetchPending on open vs closed connection, with alternate columns (headers, occurred_at, missing optional cols)
        var dto = new DateTimeOffset(2026, 12, 18, 11, 0, 0, TimeSpan.Zero);
        var id1 = Guid.NewGuid();
        var readers = new Queue<DbDataReader>(
        [
            new FakeStorageDbDataReader(
            [
                [id1, "evt", DBNull.Value, DBNull.Value, DBNull.Value, Encoding.UTF8.GetBytes("{\"tenant-id\":\"t-alt\",\"companyid\":\"c-alt\",\"arr\":[1],\"obj\":{\"x\":1}}"), dto]
            ], ["id", "type", "payload", "correlation_id", "causation_id", "headers", "occurred_at"]),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type"])
        ]);
        conn.OnExecuteReader = _ => readers.Dequeue();
        conn.OnExecuteScalar = _ => 5L;
        conn.OnExecuteNonQuery = _ => 2;

        var fetched = await repoNoTenant.FetchPendingAsync(3);
        fetched.Should().ContainSingle();
        fetched[0].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        fetched[0].Status.Should().Be((OutboxMessageStatus)1);
        fetched[0].TenantId.Should().Be("t-alt");
        fetched[0].CompanyId.Should().Be("c-alt");
        var fetchCmd = conn.ExecutedCommands[^1];
        fetchCmd.CommandText.Should().NotContain("SKIP LOCKED").And.Contain("FOR UPDATE").And.Contain("\"locked_until\"").And.NotContain("m.\"company_id\"").And.NotContain("Stryker was here!");
        fetchCmd.Parameters.Should().Contain(p => p.Name == "OwnerId" && Equals(p.Value, ownerGuid));
        fetchCmd.Parameters.Should().Contain(p => p.Name == "MaxAgeSeconds" && Equals(p.Value, 1.0));
        fetchCmd.Parameters.Should().Contain(p => p.Name == "LeaseSeconds" && Equals(p.Value, 1));

        // Open connection does NOT reopen; MarkAsDispatched/Failed/Renew/Release inspect Array parameters & DeleteOnDispatch=false count SQL
        var openConn = new FakeStorageDbConnection(ConnectionState.Open) { OnExecuteReader = _ => new FakeStorageDbDataReader([[id1, "min"]], ["id", "type"]), OnExecuteScalar = _ => 3L, OnExecuteNonQuery = _ => 2 };
        var openRepo = PostgreSqlOutboxRepository.CreateForTesting(() => openConn, Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = false, InstanceId = ownerGuid.ToString("D") }), Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = false, LeaseExpirationColumnName = "locked_until" }));
        var minFetched = await openRepo.FetchPendingAsync(2);
        openConn.OpenAsyncCount.Should().Be(0);
        minFetched.Should().ContainSingle();
        minFetched[0].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        minFetched[0].CorrelationId.Should().BeNull();
        minFetched[0].CausationId.Should().BeNull();
        minFetched[0].Headers.ToArray().Should().Equal("{}"u8.ToArray());
        minFetched[0].ProcessedAt.Should().BeNull();
        minFetched[0].DeliverAt.Should().BeNull();
        minFetched[0].Status.Should().Be((OutboxMessageStatus)1);
        minFetched[0].Error.Should().BeNull();
        minFetched[0].RetryCount.Should().Be(0);
        minFetched[0].FencingToken.Should().Be(0);

        await openRepo.MarkAsDispatchedAsync(new[] { mEmpty });
        var mdCmd = openConn.ExecutedCommands[^1];
        ((NpgsqlParameter)mdCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)mdCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)mdCmd.RawParameters!.Single(p => p.ParameterName == "FencingTokens")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Bigint);
        mdCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");

        await openRepo.MarkAsFailedAsync(new[] { mEmpty }, "e-p");
        var mfCmd = openConn.ExecutedCommands[^1];
        ((NpgsqlParameter)mfCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)mfCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)mfCmd.RawParameters!.Single(p => p.ParameterName == "FencingTokens")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Bigint);
        mfCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");
        mfCmd.Parameters.Should().Contain(p => p.Name == "MaxBackoffSeconds");

        await openRepo.RenewLeaseAsync(new[] { mEmpty }, TimeSpan.FromSeconds(10));
        var rlCmd = openConn.ExecutedCommands[^1];
        ((NpgsqlParameter)rlCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)rlCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)rlCmd.RawParameters!.Single(p => p.ParameterName == "FencingTokens")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Bigint);
        rlCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");

        await openRepo.ReleaseInFlightAsync(new[] { mEmpty }, dto);
        var relCmd = openConn.ExecutedCommands[^1];
        ((NpgsqlParameter)relCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)relCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)relCmd.RawParameters!.Single(p => p.ParameterName == "FencingTokens")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Bigint);
        relCmd.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, dto));
        relCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");

        (await openRepo.GetPendingCountAsync()).Should().Be(3L);
        openConn.ExecutedCommands[^1].CommandText.Should().Be("SELECT COUNT(*) FROM \"outbox\".\"messages\" WHERE state IN (0, 3);");

        await openRepo.GetMessageAsync(id1);
        openConn.ExecutedCommands[^1].CommandText.Should().NotContain("\"company_id\"").And.NotContain("created_at = @CreatedAt").And.NotContain("Stryker was here!");

        // Empty worker ops do NOT open connection
        int openBeforeEmpty = conn.OpenAsyncCount;
        await repoNoTenant.MarkAsDispatchedAsync(Array.Empty<OutboxMessage>());
        await repoNoTenant.MarkAsFailedAsync(Array.Empty<OutboxMessage>(), "e");
        (await repoNoTenant.RenewLeaseAsync(Array.Empty<OutboxMessage>(), TimeSpan.FromSeconds(10))).Should().Be(0);
        await repoNoTenant.ReleaseInFlightAsync(Array.Empty<OutboxMessage>());
        (await repoNoTenant.PurgeDispatchedMessagesAsync(dto, 0)).Should().Be(0);
        conn.OpenAsyncCount.Should().Be(openBeforeEmpty);

        // RenewLease validation
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.MarkAsDispatchedAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.MarkAsFailedAsync(null!, "e").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.RenewLeaseAsync(null!, TimeSpan.FromSeconds(1)).AsTask());
        (await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => repoNoTenant.RenewLeaseAsync([mEmpty], TimeSpan.Zero).AsTask())).Message.Should().Contain("Lease extension");
        await Assert.ThrowsAsync<ArgumentNullException>(() => repoNoTenant.ReleaseInFlightAsync(null!).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => repoNoTenant.FetchPendingWithTenantContextAsync(1, " ").AsTask());

        // TruncateError boundary (<= 4000 untouched vs 4001 truncated)
        var exact4000 = new string('A', 4000);
        await repoNoTenant.MarkAsFailedAsync([mEmpty], exact4000, isDeadLetter: false);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Error" && Equals(p.Value, exact4000));
        await repoNoTenant.MarkAsFailedAsync([mEmpty], new string('B', 4001), isDeadLetter: true);
        var truncVal = (string)conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "Error").Value!;
        truncVal.Length.Should().BeLessThanOrEqualTo(4000);
        truncVal.Should().Contain(" ... [TRUNCATED] ... ");

        (await repoNoTenant.RenewLeaseAsync([mEmpty], TimeSpan.FromSeconds(25))).Should().Be(2);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LeaseExtensionSeconds" && Equals(p.Value, 25.0));

        (await repoNoTenant.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(30))).Should().Be(5);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"locked_until\" IS NOT NULL");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "ReclaimLimit" && Equals(p.Value, 12));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MaxRetryCount" && Equals(p.Value, 9));

        (await repoNoTenant.GetPendingCountAsync()).Should().Be(5L);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT COUNT(*) FROM \"core\".\"outbox\" WHERE state IN (0, 3);");

        // Rollback paths when WorkerSessionContextCallback is configured and Execute throws
        var repoWithCb = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "core", TableName = "outbox" }),
            Options.Create(new PostgreSqlStorageOptions { WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask }));
        conn.OnExecuteReader = _ => throw new InvalidOperationException("boom-reader");
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoWithCb.FetchPendingAsync(1).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoWithCb.GetMessageAsync(id1).AsTask());
        conn.OnExecuteNonQuery = _ => throw new InvalidOperationException("boom-nonquery");
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoWithCb.MarkAsDispatchedAsync([mEmpty]).AsTask());
        conn.OnExecuteScalar = _ => throw new InvalidOperationException("boom-scalar");
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoWithCb.GetPendingCountAsync().AsTask());
        conn.RollbackCount.Should().BeGreaterThanOrEqualTo(4);

        // PooledList<T> contract coverage
        using var pooled = new PostgreSqlOutboxRepository.PooledList<int>(2);
        pooled[0] = 10;
        pooled[1] = 20;
        pooled[0].Should().Be(10);
        pooled.Count.Should().Be(2);
        pooled.IsReadOnly.Should().BeFalse();
        pooled.IsDisposed.Should().BeFalse();
        var copyTarget = new int[2];
        pooled.CopyTo(copyTarget, 0);
        copyTarget.Should().Equal(10, 20);
        ((System.Collections.Generic.IEnumerable<int>)pooled).ToArray().Should().Equal(10, 20);
        var nonGenList = new List<int>();
        var nonGenEnum = ((System.Collections.IEnumerable)pooled).GetEnumerator();
        while (nonGenEnum.MoveNext()) nonGenList.Add((int)nonGenEnum.Current!);
        nonGenList.Should().Equal(10, 20);
        Action badGet = () => _ = pooled[2];
        badGet.Should().Throw<ArgumentOutOfRangeException>();
        Action badSet = () => pooled[2] = 1;
        badSet.Should().Throw<ArgumentOutOfRangeException>();
        Action a1 = () => pooled.Add(1);
        a1.Should().Throw<NotSupportedException>();
        Action a2 = () => pooled.Clear();
        a2.Should().Throw<NotSupportedException>();
        Action a3 = () => _ = pooled.Contains(1);
        a3.Should().Throw<NotSupportedException>();
        Action a4 = () => _ = pooled.IndexOf(1);
        a4.Should().Throw<NotSupportedException>();
        Action a5 = () => pooled.Insert(0, 1);
        a5.Should().Throw<NotSupportedException>();
        Action a6 = () => pooled.Remove(1);
        a6.Should().Throw<NotSupportedException>();
        Action a7 = () => pooled.RemoveAt(0);
        a7.Should().Throw<NotSupportedException>();
        pooled.Dispose();
        pooled.IsDisposed.Should().BeTrue();
        pooled.Dispose(); // idempotent
    }

    [Fact]
    public async Task PostgreSql_RemainingVariantsRlsFunctionsSessionContextAndDlq_KillMutantsToOver95()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var now = new DateTimeOffset(2026, 12, 18, 13, 0, 0, TimeSpan.Zero);

        // 1. PostgreSqlOutboxRepository Variant A: EnableTenantColumn=true, UUID, fallback fn, jsonb, SkipLocked, Text owner, DeleteOnDispatch=true, LeaseExp=null
        var tenantUuid = Guid.NewGuid();
        var msgUuidTenant = CreateMsg(tenantId: tenantUuid.ToString("D"), companyId: null, corr: "c1", caus: "k1", headers: "{\"h\":1}"u8.ToArray(), deliverAt: now, status: OutboxMessageStatus.Pending);
        var msgBadUuidTenant = CreateMsg(tenantId: "not-a-uuid", companyId: null, corr: null, caus: null, headers: Array.Empty<byte>(), deliverAt: null, status: OutboxMessageStatus.Pending);

        var bulkCalls = new List<(IReadOnlyList<OutboxMessage> Records, string Sql)>();
        var optsVarA = Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "events", InstanceId = "", DeleteOnDispatch = true, LargeTableThreshold = 500, ReclaimBatchLimit = 10, MaxRetryCount = 4, MaxBackoffSeconds = 20 });
        var pgVarA = Options.Create(new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "tenant_id",
            TenantColumnIsUuid = true,
            TenantInsertFallbackSqlFunction = "app.cur_tenant()",
            UseBinaryPayload = false,
            UseSkipLocked = true,
            LockOwnerColumnIsText = true,
            LeaseExpirationColumnName = null
        });
        var repoA1 = PostgreSqlOutboxRepository.CreateForTesting(() => conn, optsVarA, pgVarA, (c, recs, sql, _) => { bulkCalls.Add((recs, sql)); return Task.CompletedTask; });
        var repoA2 = PostgreSqlOutboxRepository.CreateForTesting(() => conn, optsVarA, pgVarA);

        await repoA1.InsertAsync(msgUuidTenant, new TestTxContext(conn, tx));
        var insUuidCmd = conn.ExecutedCommands[^1];
        insUuidCmd.CommandText.Should().Contain("COALESCE(@TenantId, app.cur_tenant())").And.Contain("\"tenant_id\"");
        ((NpgsqlParameter)insUuidCmd.RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Jsonb);
        insUuidCmd.Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, tenantUuid));

        await repoA1.InsertAsync(msgBadUuidTenant, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, DBNull.Value));

        await repoA1.InsertBatchAsync(ReadOnlyMemory<OutboxMessage>.Empty, new TestTxContext(conn, tx));
        await repoA1.InsertBatchAsync(new[] { msgUuidTenant, msgBadUuidTenant }, new TestTxContext(conn, tx));
        var batchUuidCmd = conn.ExecutedCommands[^1];
        batchUuidCmd.CommandText.Should().Contain("@Payloads::jsonb[]").And.Contain("@TenantIds::uuid[]").And.Contain("COALESCE(u.tenant_id, app.cur_tenant())");

        await repoA1.InsertBulkAsync(Array.Empty<OutboxMessage>());
        await repoA1.InsertBulkAsync(Array.Empty<OutboxMessage>(), new TestTxContext(conn, tx));
        await repoA1.InsertBulkAsync(new[] { msgUuidTenant, msgBadUuidTenant });
        await repoA1.InsertBulkAsync(new[] { msgUuidTenant }, new TestTxContext(conn, tx));
        bulkCalls.Should().HaveCount(2);
        bulkCalls[0].Sql.Should().Contain("COPY \"app\".\"events\"").And.Contain("\"tenant_id\") FROM STDIN (FORMAT BINARY)");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => repoA2.InsertBulkAsync(new[] { msgUuidTenant }, new TestTxContext(conn, tx))))
            .Message.Should().Contain("Binary COPY import requires an NpgsqlConnection");

        // Variant A Fetch, MarkAsDispatched (DeleteOnDispatch=true), GetPendingCount (LargeTableThreshold), GetMessage (found + null + WorkerCallback), Purge, Reclaim (no leaseExp)
        var skipId = Guid.NewGuid();
        var okId = Guid.NewGuid();
        string[] fullCols = ["id", "type", "payload", "correlation_id", "causation_id", "headers_json", "created_at", "processed_at", "deliver_at", "state", "error", "retry_count", "fencing_token", "tenant_id", "company_id"];
        var readersA = new Queue<DbDataReader>(
        [
            new FakeStorageDbDataReader(
            [
                [skipId, "skip", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), now, null, null, 99, null, 0, 1L, "t1", "c1"],
                [okId, "ok", "{}"u8.ToArray(), "cr", "cs", "{}"u8.ToArray(), now, now, now, 1, "e", 2, 7L, "t-col", "c-col"]
            ], fullCols),
            new FakeStorageDbDataReader([[okId, "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), now, null, null, 0, null, 0, 3L, null, null]], fullCols),
            new FakeStorageDbDataReader(Array.Empty<object?[]>(), fullCols)
        ]);
        conn.OnExecuteReader = _ => readersA.Dequeue();
        var scalarsA = new Queue<object?>([DBNull.Value, 123L, 4]);
        conn.OnExecuteScalar = _ => scalarsA.Dequeue();
        conn.OnExecuteNonQuery = _ => 5;

        var fetchedA = await repoA1.FetchPendingAsync(10);
        fetchedA.Should().ContainSingle();
        fetchedA[0].Id.Should().Be(okId);
        fetchedA[0].TenantId.Should().Be("t-col");
        fetchedA[0].CompanyId.Should().Be("c-col");
        conn.ExecutedCommands[^1].CommandText.Should().Contain("FOR UPDATE SKIP LOCKED").And.Contain("m.\"tenant_id\"").And.NotContain("locked_until");
        var ownerA1 = conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value;

        await repoA1.MarkAsDispatchedAsync(new[] { msgUuidTenant });
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"app\".\"events\" m");

        (await repoA1.GetPendingCountAsync()).Should().Be(0L);
        (await repoA1.GetPendingCountAsync()).Should().Be(123L);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Threshold" && Equals(p.Value, 500L));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Schema" && Equals(p.Value, "app"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Table" && Equals(p.Value, "events"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TablePrefix" && Equals(p.Value, "events_%"));

        (await repoA1.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(15))).Should().Be(4);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("updated_at < NOW() - make_interval(secs => @StaleSeconds)").And.NotContain("locked_until");

        (await repoA1.PurgeDispatchedMessagesAsync(now, 25)).Should().Be(5);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("DELETE FROM \"app\".\"events\" m").And.Contain("LIMIT  @BatchSize");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "Cutoff" && Equals(p.Value, now));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "BatchSize" && Equals(p.Value, 25));

        var repoCbOk = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            optsVarA,
            Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, LockOwnerColumnIsText = true, WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask }));
        int commitsBeforeGet = conn.CommitCount;
        var gotOk = await repoCbOk.GetMessageAsync(okId);
        gotOk.Should().NotBeNull();
        conn.CommitCount.Should().Be(commitsBeforeGet + 1);
        (await repoCbOk.GetMessageAsync(okId, now)).Should().BeNull();
        conn.ExecutedCommands[^1].CommandText.Should().Contain("AND created_at = @CreatedAt");
        await repoA2.MarkAsDispatchedAsync(new[] { msgUuidTenant });
        conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value.Should().NotBe(ownerA1);

        // 2. Variant B: company_id varchar tenant column (no fallback) + FetchPendingWithTenantContextAsync
        var repoB = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "events", InstanceId = "node-b" }),
            Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "company_id", TenantColumnIsUuid = false, UseBinaryPayload = true }));
        var msgCompOnly = CreateMsg(tenantId: "t-fb", companyId: "c-win");
        await repoB.InsertAsync(msgCompOnly, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, "c-win"));
        await repoB.InsertAsync(CreateMsg(tenantId: "t-only", companyId: null), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, "t-only"));
        await repoA1.InsertAsync(CreateMsg(tenantId: null, companyId: tenantUuid.ToString("D")), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, tenantUuid));
        await repoA1.InsertAsync(CreateMsg(tenantId: tenantUuid.ToString("D"), companyId: Guid.NewGuid().ToString("D")), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, tenantUuid));
        await repoB.InsertBatchAsync(new[] { msgCompOnly, CreateMsg(tenantId: null, companyId: null) }, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("@TenantIds::varchar[]").And.Contain("u.tenant_id");
        var batchVarCmd = conn.ExecutedCommands[^1];
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "Types")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Varchar);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "CorrelationIds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Varchar);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "CausationIds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Varchar);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "Headers")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "DeliverAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        ((NpgsqlParameter)batchVarCmd.RawParameters!.Single(p => p.ParameterName == "TenantIds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Varchar);
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), fullCols);
        await repoB.FetchPendingWithTenantContextAsync(5, "t-ctx");
        conn.ExecutedCommands[^2].CommandText.Should().Contain("set_config");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "BatchSize" && Equals(p.Value, 5));

        // 3. Variants C & D: RLS Stored Functions (batch + single) + FormatQualifiedFunction validation
        Action badFn = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "bad!" }));
        badFn.Should().Throw<ArgumentException>().WithMessage("*Stored function name*");

        int cbCallsC = 0;
        var repoC = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "events", DeleteOnDispatch = true, MaxBackoffSeconds = 30, ReclaimBatchLimit = 20, MaxRetryCount = 6 }),
            Options.Create(new PostgreSqlStorageOptions
            {
                ClaimPendingFunctionName = "sec.claim_fn",
                CompleteMessageFunctionName = "sec.complete_one",
                FailMessageFunctionName = "sec.fail_one",
                ReclaimStaleFunctionName = "sec.reclaim",
                GetPendingCountFunctionName = "pending_cnt",
                WorkerSessionContextCallback = (_, _, _) => { cbCallsC++; return ValueTask.CompletedTask; }
            }));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), fullCols);
        conn.OnExecuteScalar = _ => 9L;
        await repoC.FetchPendingAsync(4);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT * FROM \"sec\".\"claim_fn\"(@OwnerId, @BatchSize, @LeaseSeconds);");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "BatchSize" && Equals(p.Value, 4));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LeaseSeconds");
        await repoC.MarkAsDispatchedAsync(new[] { msgCompOnly });
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"sec\".\"complete_one\"($1, $2, $3, $4);");
        conn.ExecutedCommands[^1].RawParameters!.Should().Contain(p => Equals(p.Value, msgCompOnly.Id));
        conn.ExecutedCommands[^1].RawParameters!.Should().Contain(p => Equals(p.Value, true));
        conn.ExecutedCommands[^1].RawParameters!.Should().Contain(p => Equals(p.Value, msgCompOnly.FencingToken));
        await repoC.MarkAsFailedAsync(new[] { msgCompOnly }, "err-c", isDeadLetter: true);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"sec\".\"fail_one\"($1, $2, $3, $4, $5, $6);");
        (await repoC.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(5))).Should().Be(9);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"sec\".\"reclaim\"(@StaleSeconds, @MaxAgeDays, @ReclaimLimit, @MaxRetryCount);");
        cbCallsC.Should().Be(0);
        (await repoC.GetPendingCountAsync()).Should().Be(9L);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"pending_cnt\"();");

        var repoD = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            null,
            Options.Create(new PostgreSqlStorageOptions
            {
                CompleteMessagesBatchFunctionName = "sec.complete_batch",
                FailMessagesBatchFunctionName = "sec.fail_batch"
            }));
        await repoD.MarkAsDispatchedAsync(new[] { msgCompOnly });
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"sec\".\"complete_batch\"(@OwnerId, @Ids, @CreatedAts, @DeleteOnDispatch);");
        await repoD.MarkAsFailedAsync(new[] { msgCompOnly }, "err-d", isDeadLetter: false);
        conn.ExecutedCommands[^1].CommandText.Should().Be("SELECT \"sec\".\"fail_batch\"(@OwnerId, @Ids, @CreatedAts, @State, @Error, @MaxBackoffSeconds);");
        var fbCmd = conn.ExecutedCommands[^1];
        ((NpgsqlParameter)fbCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)fbCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);

        // 4. PostgreSqlDeadLetterRepository.MoveToDeadLetterAsync (closeConn=true vs tx, null reason/lastError, true vs false)
        var dlq = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "app", TableName = "orders" }));
        int dispBefore = conn.DisposeAsyncCount;
        conn.OnExecuteScalar = _ => 1;
        (await dlq.MoveToDeadLetterAsync(okId, null!, null, 3)).Should().BeTrue();
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Maximum retries exceeded"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, DBNull.Value));

        conn.OnExecuteScalar = _ => DBNull.Value;
        (await dlq.MoveToDeadLetterAsync(okId, "Custom", "detail", 2, new TestTxContext(conn, tx))).Should().BeFalse();
        conn.DisposeAsyncCount.Should().Be(dispBefore + 1); // tx path must NOT dispose
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, "detail"));

        // 5. PostgreSqlSessionContext.ApplyDispatchContextCoreAsync & ResetSessionContextCoreAsync
        await Assert.ThrowsAsync<ArgumentNullException>(() => PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(null!, tx, new PostgreSqlStorageOptions(), default).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, null!, new PostgreSqlStorageOptions(), default).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, tx, new PostgreSqlStorageOptions { PlaneSessionSettingName = "bad!" }, default).AsTask());

        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            conn,
            tx,
            new PostgreSqlStorageOptions { PlaneSessionSettingName = "app.plane", SessionContextSettingName = "app.comp" },
            new OutboxDispatchTenantContext(null, null, null!));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "PlaneVal" && Equals(p.Value, string.Empty));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantVal" && Equals(p.Value, string.Empty));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyVal" && Equals(p.Value, string.Empty));

        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            conn,
            tx,
            new PostgreSqlStorageOptions { PlaneSessionSettingName = "app.plane", SessionContextSettingName = "app.comp" },
            new OutboxDispatchTenantContext("t-p", null, "TENANT"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "PlaneSetting" && Equals(p.Value, "app.plane"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanySetting" && Equals(p.Value, "app.comp"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "PlaneVal" && Equals(p.Value, "TENANT"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantVal" && Equals(p.Value, "t-p"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyVal" && Equals(p.Value, "t-p"));

        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            conn,
            tx,
            new PostgreSqlStorageOptions { PlaneSessionSettingName = "app.plane", SessionContextSettingName = "app.comp" },
            new OutboxDispatchTenantContext(null, "c-only", "TENANT"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantVal" && Equals(p.Value, "c-only"));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyVal" && Equals(p.Value, "c-only"));

        int cmdsBeforeReset = conn.ExecutedCommands.Count;
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(
            conn,
            effectiveIsLocal: true,
            tx,
            new PostgreSqlStorageOptions { SessionContextSettingName = "app.comp", PlaneSessionSettingName = "app.plane", AdditionalSessionContextSettingNames = ["app.extra"] });
        (conn.ExecutedCommands.Count - cmdsBeforeReset).Should().Be(3);

        int cmdsSamePlane = conn.ExecutedCommands.Count;
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(
            conn,
            effectiveIsLocal: false,
            null,
            new PostgreSqlStorageOptions { SessionContextSettingName = "app.plane", PlaneSessionSettingName = "app.plane", AdditionalSessionContextSettingNames = ["app.extra"] });
        (conn.ExecutedCommands.Count - cmdsSamePlane).Should().Be(2);

        int cmdsExtraPlane = conn.ExecutedCommands.Count;
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(
            conn,
            effectiveIsLocal: false,
            null,
            new PostgreSqlStorageOptions { SessionContextSettingName = "app.comp", PlaneSessionSettingName = "app.plane", AdditionalSessionContextSettingNames = ["app.plane"] });
        (conn.ExecutedCommands.Count - cmdsExtraPlane).Should().Be(2);

        await Assert.ThrowsAsync<ArgumentException>(() => PostgreSqlSessionContext.ResetSessionContextCoreAsync(
            conn,
            effectiveIsLocal: false,
            null,
            new PostgreSqlStorageOptions { SessionContextSettingName = "app.comp", PlaneSessionSettingName = "bad!" }).AsTask());

        // 6. RlsAwarePostgreSqlOutboxStorage with WorkerSessionContextCallback + ClaimPendingFunctionName empty + jsonb batch
        var rlsCb = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            null,
            Options.Create(new PostgreSqlStorageOptions
            {
                UseBinaryPayload = false,
                WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask,
                ClaimPendingFunctionName = ""
            }));
        rlsCb.WorkerPlaneInitSql.Should().Contain("set_config('app.current_tenant_id', '', true), ");
        await rlsCb.InsertBatchAsync(new[] { CreateMsg(tenantId: null, companyId: null, corr: null, caus: null, headers: Array.Empty<byte>(), deliverAt: null) }, new TestTxContext(conn, tx));
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "Payloads")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Jsonb);
    }

    [Fact]
    public async Task PostgreSql_ExhaustiveParameterValuesRlsStorageAndReaderEdgeCases_KillToOver95()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        var otherConn = new FakeStorageDbConnection(ConnectionState.Closed);
        var tx = new FakeStorageDbTransaction(conn);
        var otherTx = new FakeStorageDbTransaction(otherConn);
        var t1 = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var t2 = t1.AddMinutes(2);

        // 1. PostgreSqlOutboxRepository parameter values (.Value!) for InsertAsync, InsertBatchAsync, Worker ops, RLS batch & positional batch
        var m1 = new OutboxMessage(Guid.NewGuid(), "TypeA", "{\"a\":1}"u8.ToArray(), "corr-1", "caus-1", "{\"x-tenant-id\":\"ht\",\"k\":1}"u8.ToArray(), t1, null, t2, OutboxMessageStatus.Pending, 1, null)
        {
            FencingToken = 11L,
            TenantId = Guid.NewGuid().ToString("D")
        };
        var m2 = new OutboxMessage(Guid.NewGuid(), "TypeB", "{\"b\":2}"u8.ToArray(), null, null, Array.Empty<byte>(), t1.AddSeconds(5), null, null, OutboxMessageStatus.Pending, 0, null)
        {
            FencingToken = 22L,
            TenantId = null
        };

        var repoFull = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "events", InstanceId = "txt-owner", DeleteOnDispatch = false, MaxBackoffSeconds = 40, ReclaimBatchLimit = 15, MaxRetryCount = 7 }),
            Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "tenant_id", TenantColumnIsUuid = true, LockOwnerColumnIsText = true, LeaseExpirationColumnName = "locked_until", UseBinaryPayload = false }));

        await Assert.ThrowsAsync<InvalidOperationException>(() => repoFull.InsertAsync(m1, new TestTxContext(conn, null)).AsTask())
            .ContinueWith(t => t.Result.Message.Should().Contain("Active NpgsqlTransaction is required"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => repoFull.InsertAsync(m1, new TestTxContext(conn, otherTx)).AsTask())
            .ContinueWith(t => t.Result.Message.Should().Contain("Transaction does not belong"));

        // InsertAsync exact parameter values
        await repoFull.InsertAsync(m1, new TestTxContext(conn, tx));
        var i1 = conn.ExecutedCommands[^1];
        i1.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, m1.Id));
        i1.Parameters.Should().Contain(p => p.Name == "MessageType" && Equals(p.Value, "TypeA"));
        i1.Parameters.Should().Contain(p => p.Name == "Payload" && ((byte[])p.Value!).SequenceEqual(m1.Payload.ToArray()));
        i1.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "corr-1"));
        i1.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "caus-1"));
        i1.Parameters.Should().Contain(p => p.Name == "HeadersJson" && ((byte[])p.Value!).SequenceEqual(m1.Headers.ToArray()));
        i1.Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, t1));
        i1.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, t2));

        // InsertBatchAsync (2 messages) exact array values
        await repoFull.InsertBatchAsync(new[] { m1, m2 }, new TestTxContext(conn, tx));
        var bCmd = conn.ExecutedCommands[^1];
        ((Guid[])bCmd.Parameters.Single(p => p.Name == "Ids").Value!).Should().Equal(m1.Id, m2.Id);
        ((string[])bCmd.Parameters.Single(p => p.Name == "Types").Value!).Should().Equal("TypeA", "TypeB");
        ((byte[][])bCmd.Parameters.Single(p => p.Name == "Payloads").Value!)[0].Should().Equal(m1.Payload.ToArray());
        ((byte[][])bCmd.Parameters.Single(p => p.Name == "Payloads").Value!)[1].Should().Equal(m2.Payload.ToArray());
        ((string?[])bCmd.Parameters.Single(p => p.Name == "CorrelationIds").Value!).Should().Equal("corr-1", null);
        ((string?[])bCmd.Parameters.Single(p => p.Name == "CausationIds").Value!).Should().Equal("caus-1", null);
        ((byte[][])bCmd.Parameters.Single(p => p.Name == "Headers").Value!)[1].Should().Equal("{}"u8.ToArray());
        ((DateTimeOffset[])bCmd.Parameters.Single(p => p.Name == "CreatedAts").Value!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((DateTimeOffset?[])bCmd.Parameters.Single(p => p.Name == "DeliverAts").Value!).Should().Equal(t2, null);
        ((Guid?[])bCmd.Parameters.Single(p => p.Name == "TenantIds").Value!).Should().Equal(Guid.Parse(m1.TenantId!), null);

        // Worker operations (2 messages) exact PooledList / parameter values & lease SQL assertions
        var snappedParams = new Dictionary<string, object?>(StringComparer.Ordinal);
        conn.OnExecuteNonQuery = cmd =>
        {
            snappedParams.Clear();
            foreach (System.Data.Common.DbParameter p in cmd.Parameters)
            {
                snappedParams[p.ParameterName] = p.Value switch
                {
                    IList<Guid> g => g.ToArray(),
                    IList<DateTimeOffset> d => d.ToArray(),
                    IList<long> l => l.ToArray(),
                    _ => p.Value
                };
            }
            return 2;
        };
        conn.OnExecuteScalar = _ => 6;
        await repoFull.MarkAsDispatchedAsync(new[] { m1, m2 });
        var md = conn.ExecutedCommands[^1];
        md.CommandText.Should().Contain("\"locked_until\" = NULL").And.NotContain("Stryker was here!");
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((long[])snappedParams["FencingTokens"]!).Should().Equal(11L, 22L);
        md.Parameters.Should().Contain(p => p.Name == "OwnerId" && Equals(p.Value, "txt-owner"));

        await repoFull.MarkAsFailedAsync(new[] { m1, m2 }, "err-2", isDeadLetter: false);
        var mf = conn.ExecutedCommands[^1];
        mf.CommandText.Should().Contain("\"locked_until\" = NULL");
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((long[])snappedParams["FencingTokens"]!).Should().Equal(11L, 22L);
        mf.Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 3));
        mf.Parameters.Should().Contain(p => p.Name == "Error" && Equals(p.Value, "err-2"));
        mf.Parameters.Should().Contain(p => p.Name == "MaxBackoffSeconds" && Equals(p.Value, 40));
        mf.Parameters.Should().Contain(p => p.Name == "OwnerId" && Equals(p.Value, "txt-owner"));

        await repoFull.RenewLeaseAsync(new[] { m1, m2 }, TimeSpan.FromSeconds(17));
        var rl = conn.ExecutedCommands[^1];
        rl.CommandText.Should().Contain("\"locked_until\" = NOW() + make_interval(secs => @LeaseExtensionSeconds)");
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((long[])snappedParams["FencingTokens"]!).Should().Equal(11L, 22L);
        rl.Parameters.Should().Contain(p => p.Name == "OwnerId" && Equals(p.Value, "txt-owner"));
        rl.Parameters.Should().Contain(p => p.Name == "LeaseExtensionSeconds" && Equals(p.Value, 17.0));

        await repoFull.ReleaseInFlightAsync(new[] { m1, m2 }, t2);
        var rel = conn.ExecutedCommands[^1];
        rel.CommandText.Should().Contain("\"locked_until\" = NULL");
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((long[])snappedParams["FencingTokens"]!).Should().Equal(11L, 22L);
        rel.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, t2));
        rel.Parameters.Should().Contain(p => p.Name == "OwnerId" && Equals(p.Value, "txt-owner"));

        await repoFull.ReleaseInFlightAsync(new[] { m1 }, null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, DBNull.Value));

        await repoFull.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(19));
        var rec = conn.ExecutedCommands[^1];
        rec.CommandText.Should().Contain("\"locked_until\" IS NOT NULL");
        rec.Parameters.Should().Contain(p => p.Name == "StaleSeconds" && Equals(p.Value, 19));
        rec.Parameters.Should().Contain(p => p.Name == "ReclaimLimit" && Equals(p.Value, 15));
        rec.Parameters.Should().Contain(p => p.Name == "MaxRetryCount" && Equals(p.Value, 7));

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type"]);
        await repoFull.GetMessageAsync(m1.Id, t1);
        var gm = conn.ExecutedCommands[^1];
        gm.CommandText.Should().Contain(", \"tenant_id\" FROM \"app\".\"events\" WHERE id = @Id AND created_at = @CreatedAt");
        gm.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, m1.Id));
        gm.Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, t1));

        // Check DeleteOnDispatch=true count SQL, no-lease SQL, FormatQualifiedFunction ".bad", and ExecuteWorkerScalarAsync BeginTransactionCount=0 for ReclaimFn
        var repoDel = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "events", DeleteOnDispatch = true, LargeTableThreshold = 10 }),
            Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = null, ReclaimStaleFunctionName = "sec.reclaim", CompleteMessageFunctionName = "sec.comp_one", FailMessageFunctionName = "sec.fail_one", CompleteMessagesBatchFunctionName = null, FailMessagesBatchFunctionName = null, LockOwnerColumnIsText = true, WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask }));
        conn.OnExecuteScalar = _ => 11L;
        (await repoDel.GetPendingCountAsync()).Should().Be(11L);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("pg_stat_user_tables").And.NotContain("Stryker was here!");
        await repoDel.MarkAsDispatchedAsync(new[] { m1 });
        conn.ExecutedCommands[^1].RawParameters![1].Value.Should().BeOfType<string>();
        await repoDel.MarkAsFailedAsync(new[] { m1, m2 }, "f-err", isDeadLetter: false);
        conn.ExecutedCommands[^1].RawParameters![0].Value.Should().Be(m2.Id);
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters![0]).NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        conn.ExecutedCommands[^1].RawParameters![2].Value.Should().Be("f-err");
        conn.ExecutedCommands[^1].RawParameters![3].Value.Should().Be(false);
        conn.ExecutedCommands[^1].RawParameters![4].Value.Should().Be(3600);
        conn.ExecutedCommands[^1].RawParameters![5].Value.Should().Be(m2.FencingToken);
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters![5]).NpgsqlDbType.Should().Be(NpgsqlDbType.Bigint);
        int beginsBeforeReclaimFn = conn.BeginTransactionCount;
        await repoDel.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(5));
        conn.BeginTransactionCount.Should().Be(beginsBeforeReclaimFn); // useWorkerCallback == false!

        Action dotZeroFn = () => _ = PostgreSqlOutboxRepository.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = ".bad" }));
        dotZeroFn.Should().Throw<ArgumentException>().WithMessage("Stored function name*");

        // CompleteMessagesBatchFunctionName & FailMessagesBatchFunctionName parameter values
        var repoBatchFns = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { DeleteOnDispatch = true, MaxBackoffSeconds = 12 }),
            Options.Create(new PostgreSqlStorageOptions { CompleteMessagesBatchFunctionName = "sec.cb", FailMessagesBatchFunctionName = "sec.fb" }));
        await repoBatchFns.MarkAsDispatchedAsync(new[] { m1, m2 });
        var cbCmd = conn.ExecutedCommands[^1];
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        ((NpgsqlParameter)cbCmd.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)cbCmd.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        cbCmd.Parameters.Should().Contain(p => p.Name == "DeleteOnDispatch" && Equals(p.Value, true));
        cbCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");
        await repoBatchFns.MarkAsFailedAsync(new[] { m1, m2 }, "fb-e", isDeadLetter: true);
        var fbCmd = conn.ExecutedCommands[^1];
        ((Guid[])snappedParams["Ids"]!).Should().Equal(m1.Id, m2.Id);
        ((DateTimeOffset[])snappedParams["CreatedAts"]!).Should().Equal(m1.CreatedAt, m2.CreatedAt);
        fbCmd.Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 4));
        await repoBatchFns.MarkAsFailedAsync(new[] { m1 }, "fb-e2", isDeadLetter: false);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 3));
        fbCmd.Parameters.Should().Contain(p => p.Name == "Error" && Equals(p.Value, "fb-e"));
        fbCmd.Parameters.Should().Contain(p => p.Name == "MaxBackoffSeconds" && Equals(p.Value, 12));
        fbCmd.Parameters.Should().Contain(p => p.Name == "OwnerId");

        // ReadMessagesFromReaderAsync malformed/short headers & headers_json priority over headers
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [m1.Id, "t", new byte[] { 1 }, "c", "k", new byte[] { (byte)'{' }, t1], // short headers length <= 2
            [m2.Id, "t", new byte[] { 1 }, null, null, "[1]"u8.ToArray(), t2] // non-object JSON
        ], ["id", "type", "payload", "correlation_id", "causation_id", "headers_json", "occurred_at"]);
        var parsedEdge = await repoFull.FetchPendingAsync(5);
        parsedEdge.Should().HaveCount(2);
        parsedEdge[0].CreatedAt.Should().Be(t1);
        parsedEdge[0].TenantId.Should().BeNull();

        // 2. PostgreSqlDeadLetterRepository.MoveToDeadLetterAsync exact parameter values & schema table
        var dlq = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, new TestOptionsMonitor(new OutboxRuntimeOptions { SchemaName = "billing", TableName = "events" }));
        conn.OnExecuteScalar = _ => 1;
        await dlq.MoveToDeadLetterAsync(m1.Id, null!, "last", 9, new TestTxContext(conn, tx));
        var mvCmd = conn.ExecutedCommands[^1];
        mvCmd.CommandText.Should().Contain("FROM \"billing\".\"events\"");
        mvCmd.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, m1.Id));
        mvCmd.Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "Maximum retries exceeded"));
        mvCmd.Parameters.Should().Contain(p => p.Name == "LastError" && Equals(p.Value, "last"));
        mvCmd.Parameters.Should().Contain(p => p.Name == "RetryCount" && Equals(p.Value, 9));

        // 3. RlsAwarePostgreSqlOutboxStorage validation messages, defaults, and parameter values
        Action rlsNullFact = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(null!);
        rlsNullFact.Should().Throw<ArgumentNullException>();
        Action rlsBadSchema = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { SchemaName = "bad!" }));
        rlsBadSchema.Should().Throw<ArgumentException>().WithMessage("*Invalid PostgreSQL identifier*");
        Action rlsBadTable = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, Options.Create(new OutboxRuntimeOptions { TableName = "bad!" }));
        rlsBadTable.Should().Throw<ArgumentException>().WithMessage("*Invalid PostgreSQL identifier*");
        Action rlsBadTenant = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { TenantColumnName = "bad!" }));
        rlsBadTenant.Should().Throw<ArgumentException>().WithMessage("*Invalid PostgreSQL identifier*");
        Action rlsBadComp = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { CompanyColumnName = "bad!" }));
        rlsBadComp.Should().Throw<ArgumentException>().WithMessage("*Invalid PostgreSQL identifier*");
        Action rlsBadGuc = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { SessionContextSettingName = "bad!" }));
        rlsBadGuc.Should().Throw<ArgumentException>();
        Action rlsBadFbT = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { TenantInsertFallbackSqlFunction = "bad!" }));
        rlsBadFbT.Should().Throw<ArgumentException>().WithMessage("*fallback function*");
        Action rlsBadFbC = () => _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(new PostgreSqlStorageOptions { CompanyInsertFallbackSqlFunction = "bad!" }));
        rlsBadFbC.Should().Throw<ArgumentException>().WithMessage("*fallback function*");
        Action ddlBadTable = () => _ = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl(table: "bad!");
        ddlBadTable.Should().Throw<ArgumentException>();
        Action ddlBadTenant = () => _ = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl(tenantColumn: "bad!");
        ddlBadTenant.Should().Throw<ArgumentException>();
        Action ddlBadComp = () => _ = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl(companyColumn: "bad!");
        ddlBadComp.Should().Throw<ArgumentException>();

        var rlsDefaults = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn);
        await rlsDefaults.InsertAsync(m1, new TestTxContext(conn, tx));
        var dCmd = conn.ExecutedCommands[^1];
        dCmd.Parameters.Should().Contain(p => p.Name == "Id" && Equals(p.Value, m1.Id));
        dCmd.Parameters.Should().Contain(p => p.Name == "Type" && Equals(p.Value, "TypeA"));
        dCmd.Parameters.Should().Contain(p => p.Name == "Payload" && ((byte[])p.Value!).SequenceEqual(m1.Payload.ToArray()));
        dCmd.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, "corr-1"));
        dCmd.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, "caus-1"));
        dCmd.Parameters.Should().Contain(p => p.Name == "Headers" && ((byte[])p.Value!).SequenceEqual(m1.Headers.ToArray()));
        dCmd.Parameters.Should().Contain(p => p.Name == "CreatedAt" && Equals(p.Value, t1));
        dCmd.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, t2));
        ((NpgsqlParameter)dCmd.RawParameters!.Single(p => p.ParameterName == "TenantId")).NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        ((NpgsqlParameter)dCmd.RawParameters!.Single(p => p.ParameterName == "CompanyId")).NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);

        await rlsDefaults.InsertAsync(m2, new TestTxContext(conn, tx));
        var dCmd2 = conn.ExecutedCommands[^1];
        dCmd2.Parameters.Should().Contain(p => p.Name == "CorrelationId" && Equals(p.Value, DBNull.Value));
        dCmd2.Parameters.Should().Contain(p => p.Name == "CausationId" && Equals(p.Value, DBNull.Value));
        dCmd2.Parameters.Should().Contain(p => p.Name == "Headers" && Equals(p.Value, DBNull.Value));
        dCmd2.Parameters.Should().Contain(p => p.Name == "DeliverAt" && Equals(p.Value, DBNull.Value));

        var rlsVarchar = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, EnableCompanyColumn = true, TenantColumnIsUuid = false, CompanyColumnIsUuid = false }));
        await rlsVarchar.InsertAsync(CreateMsg(tenantId: "   ", companyId: "   "), new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantId" && Equals(p.Value, DBNull.Value));
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyId" && Equals(p.Value, DBNull.Value));
    }

    [Fact]
    public async Task PostgreSql_AllRemainingRepoSessionRlsSetupAndMiddlewarePaths_KillToOver95()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Closed);
        using var tx = conn.BeginTransaction();
        var t1 = new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        var m1 = new OutboxMessage(Guid.NewGuid(), "TypeA", new byte[] { 1, 2 }, "c1", "k1", new byte[] { 123, 125 }, t1, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = Guid.NewGuid().ToString(),
            CompanyId = Guid.NewGuid().ToString(),
            FencingToken = 7
        };
        var mNoHdr = new OutboxMessage(Guid.NewGuid(), "TypeB", new byte[] { 3 }, null, null, ReadOnlyMemory<byte>.Empty, t1, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = "   ",
            CompanyId = "   ",
            FencingToken = 8
        };

        // 1. PostgreSqlSessionContext: invalid PlaneSessionSettingName, CoreAsync parameters & sync IDbCommand fallback
        Action badPlane = () => _ = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { PlaneSessionSettingName = "bad!" }));
        badPlane.Should().Throw<ArgumentException>();

        var scOpts = new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.company",
            PlaneSessionSettingName = "app.plane",
            SessionContextIsLocal = true
        };
        var scCtx = new PostgreSqlSessionContext(Options.Create(scOpts));
        var ctxConn = new FakeStorageDbConnection(ConnectionState.Open);
        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            ctxConn, tx, scOpts, new OutboxDispatchTenantContext(null, null, "CONTROL"), CancellationToken.None);
        var ctxCmd = ctxConn.ExecutedCommands[^1];
        ctxCmd.CommandText.Should().Contain("set_config").And.NotContain("Stryker was here!");
        ctxCmd.Parameters.Should().Contain(p => p.Name == "PlaneSetting" && Equals(p.Value, "app.plane"));
        ctxCmd.Parameters.Should().Contain(p => p.Name == "PlaneVal" && Equals(p.Value, "CONTROL"));
        ctxCmd.Parameters.Should().Contain(p => p.Name == "TenantVal" && Equals(p.Value, string.Empty));
        ctxCmd.Parameters.Should().Contain(p => p.Name == "CompanySetting" && Equals(p.Value, "app.company"));
        ctxCmd.Parameters.Should().Contain(p => p.Name == "CompanyVal" && Equals(p.Value, string.Empty));

        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            ctxConn, tx, scOpts, new OutboxDispatchTenantContext("t-9", "c-9", "TENANT"), CancellationToken.None);
        ctxConn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "TenantVal" && Equals(p.Value, "t-9"));
        ctxConn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "CompanyVal" && Equals(p.Value, "c-9"));
        ctxConn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "PlaneVal" && Equals(p.Value, "TENANT"));

        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(ctxConn, true, tx, scOpts, CancellationToken.None);
        ctxConn.ExecutedCommands.Should().Contain(c =>
            c.Parameters.Any(p => p.Name == "SettingName" && Equals(p.Value, "app.plane")) &&
            c.Parameters.Any(p => p.Name == "TenantId" && Equals(p.Value, string.Empty)) &&
            c.Parameters.Any(p => p.Name == "IsLocal" && Equals(p.Value, true)));

        // Non-DbCommand IDbConnection exercises synchronous genericCmd.ExecuteNonQuery() path (L164-166, L358)
        var rawConn = NSubstitute.Substitute.For<IDbConnection>();
        var rawCmd = NSubstitute.Substitute.For<IDbCommand>();
        var rawParams = NSubstitute.Substitute.For<IDataParameterCollection>();
        rawConn.CreateCommand().Returns(rawCmd);
        rawCmd.CreateParameter().Returns(_ => NSubstitute.Substitute.For<IDbDataParameter>());
        rawCmd.Parameters.Returns(rawParams);
        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            rawConn, tx, scOpts, new OutboxDispatchTenantContext("t-raw", "c-raw", "TENANT"), CancellationToken.None);
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(rawConn, false, tx, scOpts, CancellationToken.None);
        rawCmd.Received(5).ExecuteNonQuery();

        // 2. PostgreSqlOutboxRepository: No-lease SQL, OwnerId Uuid vs Varchar, Varchar vs Uuid TenantIds, Lease Fetch SQL, ClaimFn+Lease, Callbacks, ReclaimFn days
        var repoNoLease = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "evt", MaxRetryCount = 4 }),
            Options.Create(new PostgreSqlStorageOptions
            {
                LeaseExpirationColumnName = null,
                LockOwnerColumnIsText = false,
                EnableTenantColumn = true,
                TenantColumnIsUuid = false,
                TenantInsertFallbackSqlFunction = "app.cur_t()"
            }));
        var repoJustClaim = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "just_claim" }));
        await repoJustClaim.FetchPendingAsync(1);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"just_claim\"(");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type", "payload", "created_at", "state", "retry_count", "fencing_token"]);
        await repoNoLease.InsertBatchAsync(new[] { m1, mNoHdr }, new TestTxContext(conn, tx));
        var ibVarchar = conn.ExecutedCommands[^1];
        ((byte[][])ibVarchar.Parameters.Single(p => p.Name == "Headers").Value!)[1].Should().Equal("{}"u8.ToArray());
        ((NpgsqlParameter)ibVarchar.RawParameters!.Single(p => p.ParameterName == "TenantIds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Varchar);

        await repoNoLease.FetchPendingAsync(12);
        var fpNoLease = conn.ExecutedCommands[^1];
        fpNoLease.CommandText.Should().NotContain("locked_until").And.NotContain("@LeaseSeconds");
        fpNoLease.Parameters.Should().NotContain(p => p.Name == "LeaseSeconds");
        ((NpgsqlParameter)fpNoLease.RawParameters!.Single(p => p.ParameterName == "OwnerId")).NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        ((NpgsqlParameter)fpNoLease.RawParameters!.Single(p => p.ParameterName == "BatchSize")).NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);

        await repoNoLease.MarkAsDispatchedAsync(new[] { m1 });
        var mdNoLease = conn.ExecutedCommands[^1];
        mdNoLease.CommandText.Should().NotContain("locked_until");
        ((NpgsqlParameter)mdNoLease.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)mdNoLease.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);

        await repoNoLease.MarkAsFailedAsync(new[] { m1 }, "e1", isDeadLetter: true);
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("locked_until");
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 4));
        await repoNoLease.MarkAsFailedAsync(new[] { m1 }, "e2", isDeadLetter: false);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "State" && Equals(p.Value, 3));

        await repoNoLease.RenewLeaseAsync(new[] { m1 }, TimeSpan.FromSeconds(10));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("locked_until");
        await repoNoLease.ReleaseInFlightAsync(new[] { m1 }, null);
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("locked_until");
        await repoNoLease.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(20));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("locked_until").And.Contain("updated_at < NOW()");

        // With LeaseExpirationColumnName & Text OwnerId & Uuid TenantIds
        var repoLease = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "evt", MaxMessageAge = TimeSpan.FromSeconds(30) }),
            Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = "exp_at", LockOwnerColumnIsText = true, EnableTenantColumn = true, TenantColumnIsUuid = true }));
        await repoLease.InsertBatchAsync(new[] { m1, mNoHdr }, new TestTxContext(conn, tx));
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "TenantIds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        await repoLease.FetchPendingAsync(7);
        var fpLease = conn.ExecutedCommands[^1];
        fpLease.CommandText.Should().Contain("\"exp_at\" IS NULL OR \"exp_at\" <= NOW()").And.Contain("\"exp_at\" = NOW() + make_interval(secs => @LeaseSeconds)");
        fpLease.Parameters.Should().Contain(p => p.Name == "LeaseSeconds").And.Contain(p => p.Name == "BatchSize" && Equals(p.Value, 7));
        fpLease.Parameters.Should().Contain(p => p.Name == "MaxAgeSeconds" && Convert.ToDouble(p.Value) >= 1.0);
        ((NpgsqlParameter)fpLease.RawParameters!.Single(p => p.ParameterName == "OwnerId")).NpgsqlDbType.Should().Be(NpgsqlDbType.Varchar);
        ((NpgsqlParameter)fpLease.RawParameters!.Single(p => p.ParameterName == "LeaseSeconds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);

        // ClaimPendingFunctionName with & without LeaseExpirationColumnName, ReclaimStaleFunctionName days + DBNull
        var repoClaimLease = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromDays(5) }),
            Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "sec.claim_fn", LeaseExpirationColumnName = "exp_at", ReclaimStaleFunctionName = "sec.rec_fn" }));
        await repoClaimLease.FetchPendingAsync(4);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LeaseSeconds");
        conn.OnExecuteScalar = _ => 3;
        (await repoClaimLease.ReclaimStaleMessagesAsync(TimeSpan.FromDays(5))).Should().Be(3);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MaxAgeDays" && Equals(p.Value, 5));
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "MaxAgeDays")).NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);
        var repoClaimMinDays = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromHours(1) }),
            Options.Create(new PostgreSqlStorageOptions { ReclaimStaleFunctionName = "sec.rec_fn" }));
        (await repoClaimMinDays.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(1))).Should().Be(3);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "MaxAgeDays" && Equals(p.Value, 1));
        conn.OnExecuteScalar = _ => null;
        (await repoClaimLease.ReclaimStaleMessagesAsync(TimeSpan.FromDays(2))).Should().Be(0);

        var repoClaimNoLease = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "sec.claim_fn", LeaseExpirationColumnName = null }));
        await repoClaimNoLease.FetchPendingAsync(4);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "LeaseSeconds" && Equals(p.Value, 60));

        // 3. Reader ordinal==0 + all columns + DBNull fallback + ExtractTenantIdsFromHeadersJson nested skips & precedence
        var hdrJsonBytes = "{\"skip_o\":{\"a\":1},\"skip_a\":[1,2],\"tenant-id\":\"ht\",\"x-tenant-id\":\"ht2\",\"companyid\":\"hc\",\"app.current_company_id\":\"hc2\"}"u8.ToArray();
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            [new byte[] { 9 }, "c-id", "k-id", hdrJsonBytes, t1, t1.AddMinutes(1), t1.AddMinutes(2), 2, "err-txt", 5, 42L, "db-comp", "db-t", "db-c", m1.Id, "T1"],
            [DBNull.Value, DBNull.Value, DBNull.Value, "{}"u8.ToArray(), DBNull.Value, DBNull.Value, DBNull.Value, 0, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, mNoHdr.Id, "T2"],
            [new byte[] { 7 }, DBNull.Value, DBNull.Value, hdrJsonBytes, t1, DBNull.Value, DBNull.Value, 0, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, DBNull.Value, Guid.NewGuid(), "T3"]
        ], ["payload", "correlation_id", "causation_id", "headers_json", "created_at", "processed_at", "deliver_at", "state", "error", "retry_count", "fencing_token", "org_col", "tenant_id", "company_id", "id", "type"]);
        var repoColTenant = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "org_col" }));
        var readAll = await repoColTenant.FetchPendingAsync(5);
        readAll.Should().HaveCount(3);
        readAll[0].Payload.ToArray().Should().Equal(9);
        readAll[0].CorrelationId.Should().Be("c-id");
        readAll[0].CausationId.Should().Be("k-id");
        readAll[0].ProcessedAt.Should().Be(t1.AddMinutes(1));
        readAll[0].DeliverAt.Should().Be(t1.AddMinutes(2));
        readAll[0].Status.Should().Be(OutboxMessageStatus.Dispatched);
        readAll[0].Error.Should().Be("err-txt");
        readAll[0].RetryCount.Should().Be(5);
        readAll[0].FencingToken.Should().Be(42L);
        readAll[0].TenantId.Should().Be("db-t");
        readAll[0].CompanyId.Should().Be("db-c");
        readAll[1].Payload.ToArray().Should().Equal("{}"u8.ToArray());
        readAll[1].Status.Should().Be(OutboxMessageStatus.Pending);
        readAll[1].RetryCount.Should().Be(0);
        readAll[2].TenantId.Should().Be("ht");
        readAll[2].CompanyId.Should().Be("hc");

        // Also test each remaining optional column at ordinal 0 & invalid headers JSON "{1}"
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [["c0", "k0", "{1}"u8.ToArray(), t1, t1, t1, 1, "e0", 3, 99L, "comp-only", m1.Id, "T"]],
            ["correlation_id", "causation_id", "headers_json", "created_at", "processed_at", "deliver_at", "state", "error", "retry_count", "fencing_token", "company_id", "id", "type"]);
        var readZero1 = await repoColTenant.FetchPendingAsync(1);
        readZero1[0].CorrelationId.Should().Be("c0");
        readZero1[0].CompanyId.Should().Be("comp-only");
        readZero1[0].TenantId.Should().Be("comp-only");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [[t1, "e1", 2, 77L, "t-ord0", "k1", m1.Id, "T"]],
            ["processed_at", "error", "retry_count", "fencing_token", "tenant_id", "causation_id", "id", "type"]);
        var readZero2 = await repoColTenant.FetchPendingAsync(1);
        readZero2[0].ProcessedAt.Should().Be(t1);
        readZero2[0].TenantId.Should().Be("t-ord0");

        // 4. RlsAwarePostgreSqlOutboxStorage: WorkerSessionContextCallback + ClaimPendingFunctionName, PayloadAsJsonb = false (Bytea)
        var rlsWorkerAndBytea = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            null,
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = true,
                EnableCompanyColumn = true,
                UseBinaryPayload = true,
                ClaimPendingFunctionName = "sec.rls_claim",
                WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask
            }));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type"]);
        await rlsWorkerAndBytea.FetchPendingAsync(3);
        await rlsWorkerAndBytea.InsertAsync(m1, new TestTxContext(conn, tx));
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Bytea);

        // 5. PostgreSqlOutboxRlsDdl, PostgreSqlOutboxSetup, PostgreSqlDeadLetterRepository, PostgreSqlSessionContextMiddleware
        PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql("public", "outbox_messages", workerRole: null)
            .Should().NotContain("Stryker was here!").And.NotContain("GRANT EXECUTE");

        var setupSc = new ServiceCollection();
        var dummyDs = new NpgsqlDataSourceBuilder("Host=127.0.0.1;Port=1;Database=x;Username=u;Password=p").Build();
        setupSc.AddOutbox(o => o.UsePostgreSql(_ => dummyDs));
        using (var setupSp = setupSc.BuildServiceProvider())
        {
            setupSp.GetService<IOptions<PostgreSqlStorageOptions>>().Should().NotBeNull();
        }
        await dummyDs.DisposeAsync();
        Action rlsSetupNullOpts = () => ((OutboxOptions)null!).UseRlsAwarePostgreSql("Host=127.0.0.1");
        rlsSetupNullOpts.Should().Throw<ArgumentNullException>();
        Action rlsSetupEmptyCs = () => new OutboxOptions(new ServiceCollection()).UseRlsAwarePostgreSql("   ");
        rlsSetupEmptyCs.Should().Throw<ArgumentException>();

        var dlqClosed = new FakeStorageDbConnection(ConnectionState.Closed);
        dlqClosed.OnExecuteScalar = _ => 1;
        var dlqRepo = PostgreSqlDeadLetterRepository.CreateForTesting(() => dlqClosed, new TestOptionsMonitor(new OutboxRuntimeOptions()));
        await dlqRepo.MoveToDeadLetterAsync(m1.Id, "explicit-reason", "err", 2);
        dlqClosed.OpenAsyncCount.Should().Be(1);
        dlqClosed.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "ErrorReason" && Equals(p.Value, "explicit-reason"));

        var mw = new PostgreSqlSessionContextMiddleware(scCtx, Options.Create(new PostgreSqlStorageOptions()), NullLogger<PostgreSqlSessionContextMiddleware>.Instance);
        Func<Task> mwNullMsg = () => mw.InvokeAsync(null!, new OutboxMessageMetadata(), (_, _, _) => ValueTask.FromResult(DispatchResult.Ok()), CancellationToken.None).AsTask();
        await mwNullMsg.Should().ThrowAsync<ArgumentNullException>();

        var metaOverride = new OutboxMessageMetadata(null, null, null, "meta-t", "meta-c", ReadOnlyMemory<MetadataEntry>.Empty);
        var resolvedMsgWins = PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            new OutboxMessage(Guid.NewGuid(), "T", new byte[] { 1 }, null, null, Array.Empty<byte>(), t1, null, null, OutboxMessageStatus.Pending, 0, null) { TenantId = "msg-t", CompanyId = "msg-c" },
            metaOverride);
        resolvedMsgWins.TenantId.Should().Be("msg-t");
        resolvedMsgWins.CompanyId.Should().Be("msg-c");
        resolvedMsgWins.ExecutionPlane.Should().Be("TENANT");

        var resolvedControl = PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            new OutboxMessage(Guid.NewGuid(), "T", new byte[] { 1 }, null, null, Array.Empty<byte>(), t1, null, null, OutboxMessageStatus.Pending, 0, null),
            default);
        resolvedControl.ExecutionPlane.Should().Be("CONTROL");

        // 6. PostgresNotificationListener short start/stop lifecycle
        await using var nDs = new NpgsqlDataSourceBuilder("Host=127.0.0.1;Port=1;Database=x;Username=u;Password=p;Timeout=1").Build();
        var nClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var listener = new PostgresNotificationListener(nDs, NullLogger<PostgresNotificationListener>.Instance, nClock, null);
        await listener.StartAsync(CancellationToken.None);
        await Task.Delay(50);
        await listener.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task PostgreSql_Final100Kills_NoLeaseStringsReaderOrdinalsPrecedenceRawParamsAndSessionNulls()
    {
        var conn = new FakeStorageDbConnection(ConnectionState.Open);
        using var tx = conn.BeginTransaction();
        var t1 = new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero);
        var customHdr = "{\"k\":1}"u8.ToArray();
        var mHdr = new OutboxMessage(Guid.NewGuid(), "TypeH", new byte[] { 1 }, "c", "k", customHdr, t1, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = Guid.NewGuid().ToString(),
            FencingToken = 5
        };
        var mEmpty = new OutboxMessage(Guid.NewGuid(), "TypeE", new byte[] { 2 }, null, null, ReadOnlyMemory<byte>.Empty, t1, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = "   ",
            FencingToken = 6
        };

        // 1. No-lease SQL must NOT contain "IS NULL OR", "make_interval", "IS NOT NULL", or "Stryker was here!"
        var repoNoLease = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "evt" }),
            Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = null, LockOwnerColumnIsText = false }));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type"]);
        await repoNoLease.FetchPendingAsync(5);
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("\" IS NULL OR").And.NotContain("@LeaseSeconds").And.NotContain("Stryker was here!");
        conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value.Should().BeOfType<Guid>();

        await repoNoLease.MarkAsDispatchedAsync(new[] { mHdr });
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("Stryker was here!");
        conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value.Should().BeOfType<Guid>();

        await repoNoLease.MarkAsFailedAsync(new[] { mHdr }, "err", isDeadLetter: false);
        var mfNo = conn.ExecutedCommands[^1];
        mfNo.CommandText.Should().NotContain("Stryker was here!");
        ((NpgsqlParameter)mfNo.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)mfNo.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);
        mfNo.Parameters.Single(p => p.Name == "OwnerId").Value.Should().BeOfType<Guid>();

        await repoNoLease.RenewLeaseAsync(new[] { mHdr }, TimeSpan.FromSeconds(10));
        var rlNo = conn.ExecutedCommands[^1];
        rlNo.CommandText.Should().NotContain("make_interval").And.NotContain("Stryker was here!");
        ((NpgsqlParameter)rlNo.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)rlNo.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);

        await repoNoLease.ReleaseInFlightAsync(new[] { mHdr }, null);
        var relNo = conn.ExecutedCommands[^1];
        relNo.CommandText.Should().NotContain("Stryker was here!");
        ((NpgsqlParameter)relNo.RawParameters!.Single(p => p.ParameterName == "Ids")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.Uuid);
        ((NpgsqlParameter)relNo.RawParameters!.Single(p => p.ParameterName == "CreatedAts")).NpgsqlDbType.Should().Be(NpgsqlDbType.Array | NpgsqlDbType.TimestampTz);

        await repoNoLease.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(15));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("IS NOT NULL").And.NotContain("Stryker was here!");

        // 2. Lease-column SQL + Uuid tenant fallback + non-empty InsertBatch headers
        var repoUuidFallback = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "app", TableName = "evt" }),
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = true,
                TenantColumnIsUuid = true,
                TenantInsertFallbackSqlFunction = "app.cur_t()",
                LeaseExpirationColumnName = "exp_at",
                LockOwnerColumnIsText = true
            }));
        await repoUuidFallback.InsertAsync(mEmpty, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("COALESCE(@TenantId, app.cur_t())").And.NotContain("Stryker was here!");
        await repoUuidFallback.InsertBatchAsync(new[] { mHdr, mEmpty }, new TestTxContext(conn, tx));
        var ibU = conn.ExecutedCommands[^1];
        ibU.CommandText.Should().Contain("COALESCE(u.tenant_id, app.cur_t())").And.NotContain("Stryker was here!");
        ((byte[][])ibU.Parameters.Single(p => p.Name == "Headers").Value!)[0].Should().Equal(customHdr);
        ((Guid?[])ibU.Parameters.Single(p => p.Name == "TenantIds").Value!).Should().Equal(Guid.Parse(mHdr.TenantId!), null);

        await repoUuidFallback.FetchPendingAsync(3);
        conn.ExecutedCommands[^1].Parameters.Single(p => p.Name == "OwnerId").Value.Should().BeOfType<string>();
        await repoUuidFallback.RenewLeaseAsync(new[] { mHdr }, TimeSpan.FromSeconds(8));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"exp_at\" = NOW() + make_interval(secs => @LeaseExtensionSeconds)").And.NotContain("Stryker was here!");
        await repoUuidFallback.ReleaseInFlightAsync(new[] { mHdr }, t1);
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"exp_at\" = NULL").And.NotContain("Stryker was here!");
        await repoUuidFallback.ReclaimStaleMessagesAsync(TimeSpan.FromSeconds(20));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("\"exp_at\" IS NOT NULL").And.NotContain("Stryker was here!");

        // 3. Reader ordinal == 0 for EVERY remaining optional column + "headers" alias + tenant precedence
        var repoOrd = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "org_col" }));

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[customHdr, mHdr.Id, "T"]], ["headers_json", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].Headers.ToArray().Should().Equal(customHdr);

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["{\"x-tenant-id\":\"hdr-col\"}"u8.ToArray(), mHdr.Id, "T"]], ["headers", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].TenantId.Should().Be("hdr-col");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[t1, mHdr.Id, "T"]], ["created_at", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].CreatedAt.Should().Be(t1);

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["caus-0", mHdr.Id, "T"]], ["causation_id", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].CausationId.Should().Be("caus-0");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[t1.AddMinutes(3), mHdr.Id, "T"]], ["deliver_at", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].DeliverAt.Should().Be(t1.AddMinutes(3));

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[2, mHdr.Id, "T"]], ["state", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].Status.Should().Be(OutboxMessageStatus.Dispatched);

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["err-0", mHdr.Id, "T"]], ["error", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].Error.Should().Be("err-0");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[4, mHdr.Id, "T"]], ["retry_count", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].RetryCount.Should().Be(4);

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[88L, mHdr.Id, "T"]], ["fencing_token", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].FencingToken.Should().Be(88L);

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["cfg-0", mHdr.Id, "T"]], ["org_col", "id", "type"]);
        var rCfgOnly = (await repoOrd.FetchPendingAsync(1))[0];
        rCfgOnly.TenantId.Should().Be("cfg-0");
        rCfgOnly.CompanyId.Should().BeNull();

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["ten-0", mHdr.Id, "T"]], ["tenant_id", "id", "type"]);
        (await repoOrd.FetchPendingAsync(1))[0].TenantId.Should().Be("ten-0");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["cmp-0", mHdr.Id, "T"]], ["company_id", "id", "type"]);
        var rCmpOrd0 = (await repoOrd.FetchPendingAsync(1))[0];
        rCmpOrd0.CompanyId.Should().Be("cmp-0");
        rCmpOrd0.TenantId.Should().Be("cmp-0");

        // Configured TenantColumnName = "company_id" vs explicit tenant/header fallback precedence
        var repoCompCfg = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnName = "company_id" }));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["db-comp-cfg", mHdr.Id, "T"]], ["company_id", "id", "type"]);
        var rDbCompCfg = (await repoCompCfg.FetchPendingAsync(1))[0];
        rDbCompCfg.CompanyId.Should().Be("db-comp-cfg");
        rDbCompCfg.TenantId.Should().Be("db-comp-cfg");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [["{\"x-company-id\":\"hdr-c\"}"u8.ToArray(), "cfg-org", "exp-c", mHdr.Id, "T"]],
            ["headers_json", "org_col", "company_id", "id", "type"]);
        var rPrec = (await repoOrd.FetchPendingAsync(1))[0];
        rPrec.CompanyId.Should().Be("exp-c");
        rPrec.TenantId.Should().Be("cfg-org");

        // 4. PostgreSqlSessionContext null options fallback + ValidateOptions (L57), null guards, AdditionalSessionContextSettingNames, canceled token
        var validDefaultCtx = new PostgreSqlSessionContext(null);
        validDefaultCtx.Should().NotBeNull();
        Action scBadSetting = () => _ = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { SessionContextSettingName = "bad!" }));
        scBadSetting.Should().Throw<ArgumentException>();
        var validCtx = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions()));
        await Assert.ThrowsAsync<ArgumentNullException>(() => validCtx.SetSessionContextAsync(null!, "t").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => validCtx.ResetSessionContextAsync(null!).AsTask());

        var extraOpts = new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.company",
            PlaneSessionSettingName = "app.plane",
            AdditionalSessionContextSettingNames = new[] { "app.extra", "app.plane" }
        };
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(null!, tx, extraOpts, new OutboxDispatchTenantContext(null, null, "CONTROL")).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, null!, extraOpts, new OutboxDispatchTenantContext(null, null, "CONTROL")).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            PostgreSqlSessionContext.ResetSessionContextCoreAsync(null!, true, tx, extraOpts).AsTask());

        PostgreSqlSessionContext.ValidateOptions(new PostgreSqlStorageOptions { AdditionalSessionContextSettingNames = Array.Empty<string>() });
        var badAdditional = new[] { "bad!" };
        Action badAdd = () => PostgreSqlSessionContext.ValidateOptions(new PostgreSqlStorageOptions { AdditionalSessionContextSettingNames = badAdditional });
        badAdd.Should().Throw<ArgumentException>();

        var rawCapturedParams = new List<IDbDataParameter>();
        var rawConn = NSubstitute.Substitute.For<IDbConnection>();
        var rawCmd = NSubstitute.Substitute.For<IDbCommand>();
        var rawParams = NSubstitute.Substitute.For<IDataParameterCollection>();
        rawConn.CreateCommand().Returns(rawCmd);
        rawCmd.CreateParameter().Returns(_ =>
        {
            var p = NSubstitute.Substitute.For<IDbDataParameter>();
            rawCapturedParams.Add(p);
            return p;
        });
        rawCmd.Parameters.Returns(rawParams);
        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(
            rawConn, tx, extraOpts, new OutboxDispatchTenantContext("t-raw", "c-raw", "TENANT"), CancellationToken.None);
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(rawConn, false, tx, extraOpts, CancellationToken.None);
        rawCapturedParams.Should().Contain(p => p.ParameterName == "PlaneSetting" && Equals(p.Value, "app.plane"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "PlaneVal" && Equals(p.Value, "TENANT"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "TenantVal" && Equals(p.Value, "t-raw"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "CompanySetting" && Equals(p.Value, "app.company"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "CompanyVal" && Equals(p.Value, "c-raw"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "SettingName" && Equals(p.Value, "app.company"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "SettingName" && Equals(p.Value, "app.extra"));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "TenantId" && Equals(p.Value, string.Empty));
        rawCapturedParams.Should().Contain(p => p.ParameterName == "IsLocal" && Equals(p.Value, false));

        using var canceledCts = new CancellationTokenSource();
        canceledCts.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(rawConn, tx, extraOpts, new OutboxDispatchTenantContext("t", "c", "TENANT"), canceledCts.Token).AsTask());
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            PostgreSqlSessionContext.ResetSessionContextCoreAsync(rawConn, true, tx, extraOpts, canceledCts.Token).AsTask());

        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(conn, true, tx, extraOpts, CancellationToken.None);
        conn.ExecutedCommands.Count(c => c.Parameters.Any(p => p.Name == "SettingName" && Equals(p.Value, "app.plane"))).Should().Be(1);

        // 5. RlsAwarePostgreSqlOutboxStorage Jsonb vs Bytea, BuildRlsTableAndPolicyDdl predicate, ClaimFn skips WorkerCallback tx, DLQ DBNull reader
        RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl().Should().Contain("current_setting('app.current_plane', true) = 'CONTROL'");
        var rlsJsonb = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            null,
            Options.Create(new PostgreSqlStorageOptions
            {
                EnableTenantColumn = true,
                EnableCompanyColumn = true,
                UseBinaryPayload = false,
                ClaimPendingFunctionName = "sec.rls_claim",
                WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask
            }));
        int txBefore = conn.BeginTransactionCount;
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(Array.Empty<object?[]>(), ["id", "type"]);
        await rlsJsonb.FetchPendingAsync(2);
        conn.BeginTransactionCount.Should().Be(txBefore);
        await rlsJsonb.InsertAsync(mHdr, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().Contain("id, type, payload, correlation_id, causation_id, headers_json, created_at, deliver_at, state");
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "Payload")).NpgsqlDbType.Should().Be(NpgsqlDbType.Jsonb);

        var dlqNulls = PostgreSqlDeadLetterRepository.CreateForTesting(() => conn, new TestOptionsMonitor(new OutboxRuntimeOptions()));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [[Guid.NewGuid(), Guid.NewGuid(), "T", new byte[] { 1 }, DBNull.Value, DBNull.Value, new byte[] { 123, 125 }, t1, t1, 2, "reason", DBNull.Value]],
            ["id", "original_message_id", "type", "payload", "correlation_id", "causation_id", "headers_json", "created_at", "dead_lettered_at", "retry_count", "error_reason", "last_error"]);
        var dlqRows = await dlqNulls.GetAsync(10);
        dlqRows.Should().ContainSingle();
        dlqRows[0].CorrelationId.Should().BeNull();
        dlqRows[0].CausationId.Should().BeNull();
        dlqRows[0].LastError.Should().BeNull();

        // 6. Additional 45+ targeted kills:
        // (a) FetchPendingWithTenantContextAsync with & without LeaseExpirationColumnName, MaxAgeSeconds >= 1.0, fallbackTenantId
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([[mHdr.Id, "T", new byte[] { 1 }, t1]], ["id", "type", "payload", "created_at"]);
        var repoLeaseMinAge = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromMilliseconds(100) }),
            Options.Create(new PostgreSqlStorageOptions { LeaseExpirationColumnName = "exp_at", LockOwnerColumnIsText = true }));
        var tenantCtxRows = await repoLeaseMinAge.FetchPendingWithTenantContextAsync(6, "fb-tenant");
        tenantCtxRows.Should().ContainSingle().Which.TenantId.Should().Be("fb-tenant");
        var fpCtxLease = conn.ExecutedCommands[^1];
        fpCtxLease.Parameters.Should().Contain(p => p.Name == "BatchSize" && Equals(p.Value, 6));
        fpCtxLease.Parameters.Should().Contain(p => p.Name == "OwnerId" && p.Value is string);
        fpCtxLease.Parameters.Should().Contain(p => p.Name == "MaxAgeSeconds" && Equals(p.Value, 1.0));
        fpCtxLease.Parameters.Should().Contain(p => p.Name == "LeaseSeconds" && Equals(p.Value, 60));
        ((NpgsqlParameter)fpCtxLease.RawParameters!.Single(p => p.ParameterName == "MaxAgeSeconds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Double);
        ((NpgsqlParameter)fpCtxLease.RawParameters!.Single(p => p.ParameterName == "LeaseSeconds")).NpgsqlDbType.Should().Be(NpgsqlDbType.Integer);

        await repoNoLease.FetchPendingWithTenantContextAsync(4, "fb-no-lease");
        conn.ExecutedCommands[^1].Parameters.Should().NotContain(p => p.Name == "LeaseSeconds");

        // (b) L166/L174-176/L514/L530/L533/L554: Varchar fallback ignored, Uuid without fallback, EnableTenantColumn=false+Uuid=true
        var repoVarcharFb = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnIsUuid = false, TenantInsertFallbackSqlFunction = "app.cur_t()" }));
        await repoVarcharFb.InsertAsync(mHdr, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("COALESCE");
        await repoVarcharFb.InsertBatchAsync(new[] { mHdr, mEmpty }, new TestTxContext(conn, tx));
        var ibVc = conn.ExecutedCommands[^1];
        ibVc.CommandText.Should().NotContain("COALESCE").And.Contain("@TenantIds::varchar[]");
        ((string?[])ibVc.Parameters.Single(p => p.Name == "TenantIds").Value!).Should().Equal(mHdr.TenantId, "   ");

        var repoUuidNoFb = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnIsUuid = true, TenantInsertFallbackSqlFunction = null }));
        await repoUuidNoFb.InsertAsync(mHdr, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("COALESCE").And.Contain("@TenantId");
        await repoUuidNoFb.InsertBatchAsync(new[] { mHdr }, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].CommandText.Should().NotContain("COALESCE").And.Contain("@TenantIds::uuid[]").And.Contain("u.tenant_id");

        var repoNoTenantUuidFlag = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = false, TenantColumnIsUuid = true }));
        await repoNoTenantUuidFlag.InsertBatchAsync(new[] { mHdr }, new TestTxContext(conn, tx));
        conn.ExecutedCommands[^1].Parameters.Should().NotContain(p => p.Name == "TenantIds");

        // (c) Positional owner Guid (L440, L442) + ReleaseInFlight without ", \"\" = NULL" (L233) + GetPendingCountFn DBNull (L1267)
        var repoPosUuid = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { CompleteMessageFunctionName = "sec.c1", FailMessageFunctionName = "sec.f1", GetPendingCountFunctionName = "sec.cnt", LockOwnerColumnIsText = false }));
        await repoPosUuid.MarkAsDispatchedAsync(new[] { mHdr });
        conn.ExecutedCommands[^1].RawParameters![1].Value.Should().BeOfType<Guid>();
        ((NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters![1]).NpgsqlDbType.Should().Be(NpgsqlDbType.Uuid);
        await repoPosUuid.MarkAsFailedAsync(new[] { mHdr }, "e", false);
        conn.ExecutedCommands[^1].RawParameters![1].Value.Should().BeOfType<Guid>();
        conn.OnExecuteScalar = _ => DBNull.Value;
        (await repoPosUuid.GetPendingCountAsync()).Should().Be(0L);
        conn.OnExecuteScalar = _ => 42;
        (await repoPosUuid.GetPendingCountAsync()).Should().Be(42L);
        relNo.CommandText.Should().NotContain(", \"\" = NULL");

        // (d) RlsAwarePostgreSqlOutboxStorage _useWorkerCallback == true when ClaimPendingFunctionName is null or whitespace (L115, L116, L120)
        var rlsCbOnly = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { ClaimPendingFunctionName = "   ", WorkerSessionContextCallback = (_, _, _) => ValueTask.CompletedTask }));
        int txB1 = conn.BeginTransactionCount;
        await rlsCbOnly.FetchPendingAsync(1);
        conn.BeginTransactionCount.Should().Be(txB1 + 1);

        // (e) PostgreSqlSessionContext unified NpgsqlParameter NpgsqlDbType checks + invalid PlaneSessionSettingName in CoreAsync + ApplyTenantSessionContextAsync guards
        var scDirectOpts = new PostgreSqlStorageOptions { SessionContextSettingName = "app.company", PlaneSessionSettingName = "app.plane", SessionContextIsLocal = true };
        await PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, tx, scDirectOpts, new OutboxDispatchTenantContext("t1", "c1", "TENANT"));
        var dcRaw = conn.ExecutedCommands[^1].RawParameters!;
        ((NpgsqlParameter)dcRaw.Single(p => p.ParameterName == "PlaneSetting")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)dcRaw.Single(p => p.ParameterName == "PlaneVal")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)dcRaw.Single(p => p.ParameterName == "TenantVal")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)dcRaw.Single(p => p.ParameterName == "CompanySetting")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)dcRaw.Single(p => p.ParameterName == "CompanyVal")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);

        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(conn, true, tx, scDirectOpts);
        var rsRaw = conn.ExecutedCommands[^1].RawParameters!;
        ((NpgsqlParameter)rsRaw.Single(p => p.ParameterName == "SettingName")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)rsRaw.Single(p => p.ParameterName == "TenantId")).NpgsqlDbType.Should().Be(NpgsqlDbType.Text);
        ((NpgsqlParameter)rsRaw.Single(p => p.ParameterName == "IsLocal")).NpgsqlDbType.Should().Be(NpgsqlDbType.Boolean);

        var badPlaneDirect = new PostgreSqlStorageOptions { SessionContextSettingName = "app.company", PlaneSessionSettingName = "bad!" };
        await Assert.ThrowsAsync<ArgumentException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, tx, badPlaneDirect, new OutboxDispatchTenantContext(null, null, "CONTROL")).AsTask());
        var badPlaneOnlyReset = new PostgreSqlStorageOptions { SessionContextSettingName = "app.company", PlaneSessionSettingName = "bad!" };
        await Assert.ThrowsAsync<ArgumentException>(() =>
            PostgreSqlSessionContext.ResetSessionContextCoreAsync(conn, true, tx, badPlaneOnlyReset).AsTask());

        var ctxLocalFalse = new PostgreSqlSessionContext(Options.Create(new PostgreSqlStorageOptions { SessionContextIsLocal = false, AdditionalSessionContextSettingNames = null! }));
        await Assert.ThrowsAsync<ArgumentNullException>(() => ctxLocalFalse.ApplyTenantSessionContextAsync((IDbConnection)null!, "t").AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => PostgreSqlSessionContext.ApplyTenantSessionContextCoreAsync(null!, "t", false, null, new PostgreSqlStorageOptions(), CancellationToken.None).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => PostgreSqlSessionContext.ApplyTenantSessionContextCoreAsync(conn, "t", false, null, null!, CancellationToken.None).AsTask());
        await ctxLocalFalse.ApplyTenantSessionContextAsync(conn, "t-null-extra", isLocal: null, transaction: null);
        conn.ExecutedCommands[^1].Parameters.Should().Contain(p => p.Name == "IsLocal" && Equals(p.Value, false));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            PostgreSqlSessionContext.ApplyTenantSessionContextCoreAsync(conn, "t", true, null, new PostgreSqlStorageOptions(), CancellationToken.None).AsTask());
        await Assert.ThrowsAsync<InvalidOperationException>(() => validCtx.SetSessionContextAsync("t").AsTask());

        // (f) Final 20+ kills: ContainsSetting(null) (L302), whitespace PlaneSessionSettingName (L127, L129),
        //     SetSessionContextAsync(tenant, isLocal: true) with _options.SessionContextIsLocal=false (L84),
        //     EnableTenantColumn=false & TenantColumnName="org_col" reads company_id (L838, L891),
        //     FetchPendingWithTenantContextAsync resolvedCompanyId beats fallbackTenantId (L892),
        //     RlsAware WorkerSessionContextCallback mutation rules (L115, L116),
        //     PooledList._array = null on Dispose (L1597), DLQ Payload RawParameter (L170)
        var nullExtraOpts = new PostgreSqlStorageOptions { AdditionalSessionContextSettingNames = null! };
        int cmdBeforeResetNull = conn.ExecutedCommands.Count;
        await PostgreSqlSessionContext.ResetSessionContextCoreAsync(conn, false, null, nullExtraOpts);
        conn.ExecutedCommands.Skip(cmdBeforeResetNull).Should().Contain(c => c.Parameters.Any(p => p.Name == "SettingName" && Equals(p.Value, "app.current_plane")));

        var wsPlaneOpts = new PostgreSqlStorageOptions { SessionContextSettingName = "app.company", PlaneSessionSettingName = "   " };
        await Assert.ThrowsAsync<ArgumentException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, tx, wsPlaneOpts, new OutboxDispatchTenantContext(null, null, "CONTROL")).AsTask());

        await using var scDs = new NpgsqlDataSourceBuilder("Host=127.0.0.1;Port=1;Database=x;Username=u;Password=p").Build();
        var ctxDsFalse = new PostgreSqlSessionContext(scDs, Options.Create(new PostgreSqlStorageOptions { SessionContextIsLocal = false }));
        await Assert.ThrowsAsync<InvalidOperationException>(() => ctxDsFalse.SetSessionContextAsync("t", isLocal: true).AsTask());

        var repoDisabledTenant = PostgreSqlOutboxRepository.CreateForTesting(
            () => conn, null, Options.Create(new PostgreSqlStorageOptions { EnableTenantColumn = false, TenantColumnName = "org_col" }));
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["co-val", mHdr.Id, "T"]], ["company_id", "id", "type"]);
        var disTenantRow = (await repoDisabledTenant.FetchPendingAsync(1))[0];
        disTenantRow.CompanyId.Should().Be("co-val");
        disTenantRow.TenantId.Should().Be("co-val");

        conn.OnExecuteReader = _ => new FakeStorageDbDataReader([["co-wins", mHdr.Id, "T"]], ["company_id", "id", "type"]);
        var fbRow = (await repoLeaseMinAge.FetchPendingWithTenantContextAsync(1, "fb-loses"))[0];
        fbRow.TenantId.Should().Be("co-wins");

        var optsDefaultCb = new PostgreSqlStorageOptions { WorkerSessionContextCallback = null, ClaimPendingFunctionName = null };
        _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(optsDefaultCb));
        optsDefaultCb.WorkerSessionContextCallback.Should().NotBeNull();

        var optsSkipCb = new PostgreSqlStorageOptions { WorkerSessionContextCallback = null, ClaimPendingFunctionName = "sec.c" };
        _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(optsSkipCb));
        optsSkipCb.WorkerSessionContextCallback.Should().BeNull();

        Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, ValueTask> customWorkerCb = (_, _, _) => ValueTask.CompletedTask;
        var optsKeepCb = new PostgreSqlStorageOptions { WorkerSessionContextCallback = customWorkerCb, ClaimPendingFunctionName = null };
        _ = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(() => conn, null, Options.Create(optsKeepCb));
        optsKeepCb.WorkerSessionContextCallback.Should().BeSameAs(customWorkerCb);

        Action pooledDisposedRead = () => _ = ((IList<Guid>)mfNo.RawParameters!.Single(p => p.ParameterName == "Ids").Value!).First();
        pooledDisposedRead.Should().Throw<NullReferenceException>();

        await dlqNulls.InsertAsync(new DeadLetterMessage(Guid.NewGuid(), mHdr.Id, "T", new byte[] { 9, 8 }, null, null, new byte[] { 123, 125 }, t1, t1, 1, "r", null), new TestTxContext(conn, tx));
        var dlqInsPayload = (NpgsqlParameter)conn.ExecutedCommands[^1].RawParameters!.Single(p => p.ParameterName == "Payload");
        ((byte[])dlqInsPayload.Value!).Should().Equal(9, 8);

        // (g) Additional 24+ targeted kills across RlsAwarePostgreSqlOutboxStorage, PostgreSqlSessionContext, PostgreSqlOutboxRepository, and Middleware
        var pubRls = new RlsAwarePostgreSqlOutboxStorage(
            scDs,
            Options.Create(new OutboxRuntimeOptions()),
            Options.Create(new PostgreSqlStorageOptions { EnableCompanyColumn = true }));
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertAsync(mHdr, null!).AsTask()))
            .Message.Should().Contain("requires an active NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertBatchAsync(new[] { mHdr }, null!).AsTask()))
            .Message.Should().Contain("requires an active NpgsqlConnection");
        using var halfNpgsqlConn = new NpgsqlConnection("Host=127.0.0.1;Database=x");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertAsync(mHdr, new TestTxContext(halfNpgsqlConn, tx)).AsTask()))
            .Message.Should().Contain("requires an active NpgsqlConnection");
        (await Assert.ThrowsAsync<InvalidOperationException>(() => pubRls.InsertBatchAsync(new[] { mHdr }, new TestTxContext(halfNpgsqlConn, tx)).AsTask()))
            .Message.Should().Contain("requires an active NpgsqlConnection");

        var testRlsCo = RlsAwarePostgreSqlOutboxStorage.CreateForTesting(
            () => conn,
            Options.Create(new OutboxRuntimeOptions()),
            Options.Create(new PostgreSqlStorageOptions { EnableCompanyColumn = true }));
        var otherConn = new FakeStorageDbConnection(ConnectionState.Open);
        using var otherTx = otherConn.BeginTransaction();
        (await Assert.ThrowsAsync<InvalidOperationException>(() => testRlsCo.InsertBatchAsync(new[] { mHdr }, new TestTxContext(conn, otherTx)).AsTask()))
            .Message.Should().Contain("requires an active NpgsqlConnection");

        await Assert.ThrowsAsync<ArgumentNullException>(() => validCtx.ApplyDispatchContextAsync(null!, null!, default).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => validCtx.ApplyDispatchContextAsync(halfNpgsqlConn, null!, default).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => validCtx.ApplyTenantSessionContextAsync((NpgsqlConnection)null!, "t").AsTask());
        (await Assert.ThrowsAsync<ArgumentException>(() =>
            PostgreSqlSessionContext.ApplyDispatchContextCoreAsync(conn, tx, new PostgreSqlStorageOptions { PlaneSessionSettingName = "bad!" }, default).AsTask()))
            .Message.Should().Contain("Plane session context setting name");

        int beforeStatic = conn.ExecutedCommands.Count;
        await PostgreSqlOutboxRepository.ApplyTenantSessionContextAsync(
            conn, "t-static-opt", isLocal: true, tx, new PostgreSqlStorageOptions { SessionContextSettingName = "app.static_opt_name" });
        conn.ExecutedCommands.Skip(beforeStatic).Should().Contain(c => c.Parameters.Any(p => p.Name == "SettingName" && Equals(p.Value, "app.static_opt_name")));

        // EnableTenantColumn=false ignores configured org_col even when present and reads company_id
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [["wrong-org", "right-company", mHdr.Id, "T"]],
            ["org_col", "company_id", "id", "type"]);
        var disBothRow = (await repoDisabledTenant.FetchPendingAsync(1))[0];
        disBothRow.CompanyId.Should().Be("right-company");
        disBothRow.TenantId.Should().Be("right-company");

        // Header company_id beats fallbackTenantId when no DB tenant/company columns exist
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
            [["{\"a\":\"1\",\"x-company-id\":\"hdr-co-wins\"}"u8.ToArray(), mHdr.Id, "T"]],
            ["headers_json", "id", "type"]);
        var hdrCoWinsRow = (await repoOrd.FetchPendingWithTenantContextAsync(1, "fb-loses"))[0];
        hdrCoWinsRow.CompanyId.Should().Be("hdr-co-wins");
        hdrCoWinsRow.TenantId.Should().Be("hdr-co-wins");

        // JSON headers edge cases: 2-byte "[]", 3-byte " []" (StartArray), and multi-key extraction
        conn.OnExecuteReader = _ => new FakeStorageDbDataReader(
        [
            ["[]"u8.ToArray(), mHdr.Id, "T1"],
            [" []"u8.ToArray(), Guid.NewGuid(), "T2"],
            ["{\"other\":\"v\",\"x-tenant-id\":\"t-m\",\"x-company-id\":\"c-m\"}"u8.ToArray(), Guid.NewGuid(), "T3"]
        ], ["headers_json", "id", "type"]);
        var jsonEdgeRows = await repoOrd.FetchPendingAsync(0);
        jsonEdgeRows.Should().HaveCount(3);
        jsonEdgeRows[0].TenantId.Should().BeNull();
        jsonEdgeRows[1].TenantId.Should().BeNull();
        jsonEdgeRows[2].TenantId.Should().Be("t-m");
        jsonEdgeRows[2].CompanyId.Should().Be("c-m");

        // Whitespace-only TenantId/CompanyId resolves to CONTROL plane
        var wsPlaneResolved = PostgreSqlSessionContextMiddleware.ResolveDispatchContext(
            new OutboxMessage(Guid.NewGuid(), "T", new byte[] { 1 }, null, null, Array.Empty<byte>(), t1, null, null, OutboxMessageStatus.Pending, 0, null) { TenantId = "   ", CompanyId = "   " },
            default);
        wsPlaneResolved.ExecutionPlane.Should().Be("CONTROL");

        // Exercise WriteBinaryImportRowsAsync across UUID/Varchar/Disabled TenantColumn, CorrelationId/CausationId/Headers/DeliverAt null vs non-null
        var tenantGuid = Guid.NewGuid();
        var rowFull = new OutboxMessage(Guid.NewGuid(), "Evt1", new byte[] { 7, 8 }, "corr-b", "caus-b", "{\"k\":\"v\"}"u8.ToArray(), t1, null, t1.AddMinutes(5), OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = tenantGuid.ToString()
        };
        var rowEmpty = new OutboxMessage(Guid.NewGuid(), "Evt2", new byte[] { 9 }, null, null, ReadOnlyMemory<byte>.Empty, t1, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = "   "
        };
        var rowBadGuid = rowEmpty with { Id = Guid.NewGuid(), TenantId = "not-a-guid" };

        var starts = 0;
        var writes = new List<(object? Value, NpgsqlDbType? Type)>();
        await PostgreSqlOutboxRepository.WriteBinaryImportRowsAsync(
            [rowFull, rowEmpty, rowBadGuid],
            new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnIsUuid = true },
            NpgsqlDbType.Bytea,
            static r => r.TenantId,
            _ => { starts++; return Task.CompletedTask; },
            (v, dt, _) => { writes.Add((v, dt)); return Task.CompletedTask; },
            _ => { writes.Add((null, null)); return Task.CompletedTask; },
            CancellationToken.None);
        starts.Should().Be(3);
        writes.Should().Contain(w => Equals(w.Value, "corr-b") && w.Type == NpgsqlDbType.Varchar);
        writes.Should().Contain(w => Equals(w.Value, "caus-b") && w.Type == NpgsqlDbType.Varchar);
        writes.Should().Contain(w => Equals(w.Value, tenantGuid) && w.Type == NpgsqlDbType.Uuid);
        writes.Should().Contain(w => w.Value is byte[] && w.Type == NpgsqlDbType.Bytea);
        writes.Count(w => w.Value is null && w.Type is null).Should().Be(8); // rowEmpty: corr,caus,deliver,tenant (4) + rowBadGuid: corr,caus,deliver,tenant (4)

        var varcharWrites = new List<(object? Value, NpgsqlDbType? Type)>();
        await PostgreSqlOutboxRepository.WriteBinaryImportRowsAsync(
            [rowBadGuid, rowEmpty],
            new PostgreSqlStorageOptions { EnableTenantColumn = true, TenantColumnIsUuid = false },
            NpgsqlDbType.Jsonb,
            static r => r.TenantId,
            _ => Task.CompletedTask,
            (v, dt, _) => { varcharWrites.Add((v, dt)); return Task.CompletedTask; },
            _ => { varcharWrites.Add((null, null)); return Task.CompletedTask; },
            CancellationToken.None);
        varcharWrites.Should().Contain(w => Equals(w.Value, "not-a-guid") && w.Type == NpgsqlDbType.Varchar);
        varcharWrites.Count(w => w.Value is null && w.Type is null).Should().Be(7); // rowBadGuid (3 nulls) + rowEmpty (4 nulls incl. whitespace tenant)

        var noTenantWrites = new List<(object? Value, NpgsqlDbType? Type)>();
        await PostgreSqlOutboxRepository.WriteBinaryImportRowsAsync(
            [rowFull],
            new PostgreSqlStorageOptions { EnableTenantColumn = false },
            NpgsqlDbType.Jsonb,
            static r => r.TenantId,
            _ => Task.CompletedTask,
            (v, dt, _) => { noTenantWrites.Add((v, dt)); return Task.CompletedTask; },
            _ => { noTenantWrites.Add((null, null)); return Task.CompletedTask; },
            CancellationToken.None);
        noTenantWrites.Should().HaveCount(11);
    }
}
