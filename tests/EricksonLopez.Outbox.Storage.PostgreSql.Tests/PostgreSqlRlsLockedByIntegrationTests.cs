// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Dapper;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Pipeline;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

[Collection("PostgreSql")]
[Trait("Category", "Integration")]
public sealed class PostgreSqlRlsLockedByIntegrationTests
{
    private readonly PostgreSqlContainerFixture _fixture;

    public PostgreSqlRlsLockedByIntegrationTests(PostgreSqlContainerFixture fixture)
    {
        _fixture = fixture;
    }

    private sealed record TenantCreatedEvent(Guid TenantId);

    private sealed class SimpleJsonOutboxSerializer : IOutboxSerializer
    {
        public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) =>
            Encoding.UTF8.GetBytes("{\"event\":\"tenant.created\"}");

        public void Serialize<T>(T message, IBufferWriter<byte> writer)
        {
            var bytes = Encoding.UTF8.GetBytes("{\"event\":\"tenant.created\"}");
            var span = writer.GetSpan(bytes.Length);
            bytes.CopyTo(span);
            writer.Advance(bytes.Length);
        }

        public T Deserialize<T>(ReadOnlySpan<byte> payload) => default!;
    }

    [Fact]
    public async Task ForceRlsWithAppUserAndLockedBySchema_PreCommitFlushClaimRehydrateCompleteAndFail_SucceedsEndToEnd()
    {
        const string rlsSchema = "outbox_rls_test";
        const string rlsTable = "messages";
        const string workerRole = "app_user_outbox_rls";
        const string workerPass = "AppUser_Rls_Test_#2026!";

        var tenantA = Guid.Parse("11111111-1111-7000-8000-000000000001");
        var companyA = Guid.Parse("22222222-2222-7000-8000-000000000002");

        await using (var adminConn = await _fixture.DataSource.OpenConnectionAsync())
        {
            var setupDdl = $$"""
                DROP SCHEMA IF EXISTS {{rlsSchema}} CASCADE;
                CREATE SCHEMA {{rlsSchema}};

                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{{workerRole}}') THEN
                        CREATE ROLE {{workerRole}} LOGIN PASSWORD '{{workerPass}}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                    ELSE
                        ALTER ROLE {{workerRole}} WITH LOGIN PASSWORD '{{workerPass}}' NOSUPERUSER NOBYPASSRLS;
                    END IF;
                END
                $$;

                CREATE OR REPLACE FUNCTION {{rlsSchema}}.current_company_id()
                RETURNS UUID
                LANGUAGE sql
                STABLE
                AS $$
                    SELECT NULLIF(current_setting('app.current_company_id', true), '')::uuid;
                $$;

                -- Intentionally defines locked_by VARCHAR(64) and locked_until TIMESTAMPTZ WITHOUT owner_id!
                CREATE TABLE {{rlsSchema}}.{{rlsTable}} (
                    id UUID PRIMARY KEY,
                    company_id UUID NULL,
                    type VARCHAR(500) NOT NULL,
                    payload JSONB NOT NULL,
                    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    processed_at TIMESTAMPTZ NULL,
                    error TEXT NULL,
                    correlation_id VARCHAR(255) NULL,
                    causation_id VARCHAR(255) NULL,
                    headers_json JSONB NULL,
                    deliver_at TIMESTAMPTZ NULL,
                    state INT NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NULL,
                    retry_count INT NOT NULL DEFAULT 0,
                    fencing_token BIGINT NOT NULL DEFAULT 0,
                    locked_until TIMESTAMPTZ NULL,
                    locked_by VARCHAR(64) NULL
                );

                ALTER TABLE {{rlsSchema}}.{{rlsTable}} ENABLE ROW LEVEL SECURITY;
                ALTER TABLE {{rlsSchema}}.{{rlsTable}} FORCE ROW LEVEL SECURITY;

                CREATE POLICY tenant_isolation ON {{rlsSchema}}.{{rlsTable}}
                    AS RESTRICTIVE FOR ALL
                    TO PUBLIC
                    USING (company_id = {{rlsSchema}}.current_company_id())
                    WITH CHECK (company_id = {{rlsSchema}}.current_company_id());

                CREATE POLICY rls_permissive ON {{rlsSchema}}.{{rlsTable}}
                    AS PERMISSIVE FOR ALL
                    TO PUBLIC
                    USING (true)
                    WITH CHECK (true);

                GRANT USAGE ON SCHEMA {{rlsSchema}} TO {{workerRole}};
                GRANT SELECT, INSERT, UPDATE, DELETE ON {{rlsSchema}}.{{rlsTable}} TO {{workerRole}};
                GRANT EXECUTE ON FUNCTION {{rlsSchema}}.current_company_id() TO {{workerRole}};
                """;

            await adminConn.ExecuteAsync(setupDdl);

            var securityDefinerDdl = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(
                schema: rlsSchema,
                table: rlsTable,
                lockOwnerColumn: "locked_by",
                leaseExpirationColumn: "locked_until",
                tenantColumn: "company_id",
                workerRole: workerRole);

            await adminConn.ExecuteAsync(securityDefinerDdl);
        }

        var builder = new NpgsqlConnectionStringBuilder(_fixture.Container.GetConnectionString())
        {
            Username = workerRole,
            Password = workerPass,
            Pooling = true
        };

        await using var appUserDataSource = NpgsqlDataSource.Create(builder.ConnectionString);

        var runtimeOpts = new OutboxRuntimeOptions
        {
            SchemaName = rlsSchema,
            TableName = rlsTable,
            DeleteOnDispatch = false,
            InstanceId = Guid.CreateVersion7().ToString("D")
        };

        var pgOpts = new PostgreSqlStorageOptions()
            .ConfigureRlsLockedBySchema(
                claimPendingFunction: $"{rlsSchema}.claim_pending_messages",
                completeMessageFunction: $"{rlsSchema}.complete_outbox_message",
                failMessageFunction: $"{rlsSchema}.fail_outbox_message",
                tenantInsertFallbackSqlFunction: $"{rlsSchema}.current_company_id()");
        pgOpts.ReclaimStaleFunctionName = $"{rlsSchema}.reclaim_stale_messages";
        pgOpts.GetPendingCountFunctionName = $"{rlsSchema}.get_pending_count";

        var repo = new PostgreSqlOutboxRepository(
            appUserDataSource,
            Options.Create(runtimeOpts),
            Options.Create(pgOpts));

        var collector = new ScopedOutboxCollector(
            repo,
            new SimpleJsonOutboxSerializer(),
            new InMemoryMessageTypeResolver([("tenancy.tenant.created.v1", typeof(TenantCreatedEvent))]),
            Options.Create(runtimeOpts),
            new OutboxMetrics());

        // 1. Pre-commit Rollback Test: staged event flushed before rollback leaves 0 rows!
        await using (var rollbackConn = await appUserDataSource.OpenConnectionAsync())
        await using (var rollbackTx = await rollbackConn.BeginTransactionAsync())
        {
            await rollbackConn.ExecuteAsync(
                "SELECT set_config('app.current_company_id', @Cid, true);",
                new { Cid = companyA.ToString("D") },
                rollbackTx);

            collector.Enqueue(
                new TenantCreatedEvent(tenantA),
                new OutboxMessageMetadata("corr-rb", null, null, tenantA.ToString("D"), companyA.ToString("D")));

            (await collector.FlushBeforeCommitAsync(rollbackConn, rollbackTx)).Should().Be(1);
            await rollbackTx.RollbackAsync();
        }

        (await repo.GetPendingCountAsync()).Should().Be(0L, "rolled-back pre-commit outbox flush must leave zero rows");

        // 2. Pre-commit Atomic Commit Test as app_user under FORCE RLS!
        await using (var commitConn = await appUserDataSource.OpenConnectionAsync())
        await using (var commitTx = await commitConn.BeginTransactionAsync())
        {
            await commitConn.ExecuteAsync(
                "SELECT set_config('app.current_company_id', @Cid, true);",
                new { Cid = companyA.ToString("D") },
                commitTx);

            collector.Enqueue(
                new TenantCreatedEvent(tenantA),
                new OutboxMessageMetadata("corr-ok-1", "caus-1", null, tenantA.ToString("D"), companyA.ToString("D")));
            collector.Enqueue(
                new TenantCreatedEvent(tenantA),
                new OutboxMessageMetadata("corr-fail-2", "caus-2", null, tenantA.ToString("D"), companyA.ToString("D")));

            (await collector.FlushBeforeCommitAsync(commitConn, commitTx)).Should().Be(2);
            await commitTx.CommitAsync();
        }

        // Verify raw uncontextualized SELECT by app_user returns 0 rows (proving FORCE RLS is strictly active!)
        await using (var rawCheckConn = await appUserDataSource.OpenConnectionAsync())
        {
            var rawVisible = await rawCheckConn.ExecuteScalarAsync<int>($"SELECT COUNT(*) FROM {rlsSchema}.{rlsTable};");
            rawVisible.Should().Be(0, "uncontextualized app_user query must be blocked by FORCE ROW LEVEL SECURITY");
        }

        // 3. Background Worker Claim via SECURITY DEFINER under app_user (0 ambient GUCs!)
        (await repo.GetPendingCountAsync()).Should().Be(2L);
        var claimed = await repo.FetchPendingAsync(10);
        claimed.Should().HaveCount(2);

        var msg1 = claimed[0];
        var msg2 = claimed[1];
        msg1.TenantId.Should().Be(tenantA.ToString("D"));
        msg1.CompanyId.Should().Be(companyA.ToString("D"));

        // 4. Per-Message Context Rehydration Middleware verification
        OutboxDispatchTenantContext? observedContext = null;
        pgOpts.PerMessageDispatchScopeCallback = (_, _, ctx, _) =>
        {
            observedContext = ctx;
            return ValueTask.FromResult<IDisposable?>(null);
        };

        var sessionCtx = new PostgreSqlSessionContext(appUserDataSource, Options.Create(pgOpts));
        var dispatchAccessor = new AmbientOutboxDispatchContextAccessor();
        var middleware = new PostgreSqlSessionContextMiddleware(
            sessionCtx,
            Options.Create(pgOpts),
            NullLogger<PostgreSqlSessionContextMiddleware>.Instance,
            dispatchAccessor);

        var dispatchMeta = new OutboxMessageMetadata(
            msg1.CorrelationId,
            msg1.CausationId,
            msg1.MessageType,
            msg1.TenantId,
            msg1.CompanyId);

        var dispatchOutcome = await middleware.InvokeAsync(
            msg1,
            dispatchMeta,
            (_, _, _) =>
            {
                dispatchAccessor.Current.Should().NotBeNull();
                dispatchAccessor.Current!.Value.TenantId.Should().Be(tenantA.ToString("D"));
                dispatchAccessor.Current!.Value.CompanyId.Should().Be(companyA.ToString("D"));
                dispatchAccessor.Current!.Value.ExecutionPlane.Should().Be("TENANT");
                return ValueTask.FromResult(DispatchResult.Ok());
            },
            CancellationToken.None);

        dispatchOutcome.Success.Should().BeTrue();
        observedContext.Should().NotBeNull();
        observedContext!.Value.CompanyId.Should().Be(companyA.ToString("D"));

        // 5. Complete msg1 and Fail msg2 via SECURITY DEFINER functions as app_user!
        await repo.MarkAsDispatchedAsync([msg1]);
        await repo.MarkAsFailedAsync([msg2], "Simulated downstream broker timeout", isDeadLetter: false);

        await using (var adminVerify = await _fixture.DataSource.OpenConnectionAsync())
        {
            var row1 = await adminVerify.QuerySingleAsync<(int state, string? locked_by, DateTimeOffset? processed_at)>(
                $"SELECT state, locked_by, processed_at FROM {rlsSchema}.{rlsTable} WHERE id = @Id;",
                new { msg1.Id });
            row1.state.Should().Be(2);
            row1.locked_by.Should().BeNull();
            row1.processed_at.Should().NotBeNull();

            var row2 = await adminVerify.QuerySingleAsync<(int state, int retry_count, string? locked_by, string? error)>(
                $"SELECT state, retry_count, locked_by, error FROM {rlsSchema}.{rlsTable} WHERE id = @Id;",
                new { msg2.Id });
            row2.state.Should().Be(3);
            row2.retry_count.Should().Be(1);
            row2.locked_by.Should().BeNull();
            row2.error.Should().Contain("Simulated downstream broker timeout");
        }
    }
}
