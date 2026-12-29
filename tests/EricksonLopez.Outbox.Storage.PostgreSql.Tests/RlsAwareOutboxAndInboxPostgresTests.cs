// Copyright © Erickson Lopez. MIT License.
using System;
using AwesomeAssertions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

public sealed class RlsAwareOutboxAndInboxPostgresTests
{
    [Fact]
    public void RlsAwarePostgreSqlOutboxStorage_BuildsDualTenantAndCompanySqlAndTransactionScopedWorkerGucs()
    {
        using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=outbox_unit_test;Username=app_user;Password=secret");
        var storageOpts = new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "tenant_id",
            TenantColumnIsUuid = true,
            TenantInsertFallbackSqlFunction = "core.current_tenant_id()",
            EnableCompanyColumn = true,
            CompanyColumnName = "company_id",
            CompanyColumnIsUuid = true,
            CompanyInsertFallbackSqlFunction = "core.current_company_id()",
            MaxInsertBatchChunkSize = 1000
        };

        var storage = new RlsAwarePostgreSqlOutboxStorage(
            dataSource,
            Options.Create(new OutboxRuntimeOptions { SchemaName = "outbox", TableName = "messages" }),
            Options.Create(storageOpts));

        storage.DualScopeInsertSql.Should().Contain("\"tenant_id\", \"company_id\"");
        storage.DualScopeInsertSql.Should().Contain("COALESCE(@TenantId, core.current_tenant_id())");
        storage.DualScopeInsertSql.Should().Contain("COALESCE(@CompanyId, core.current_company_id())");
        storage.WorkerPlaneInitSql.Should().Contain("set_config('app.current_plane', 'CONTROL', true)");
        storage.WorkerPlaneInitSql.Should().NotContain("false");
        storage.MaxBatchChunkSize.Should().Be(1000);

        var ddl = RlsAwarePostgreSqlOutboxStorage.BuildRlsTableAndPolicyDdl("outbox", "messages");
        ddl.Should().Contain("fencing_token BIGINT NOT NULL DEFAULT 0");
        ddl.Should().Contain("ENABLE ROW LEVEL SECURITY");
        ddl.Should().Contain("FORCE ROW LEVEL SECURITY");
        ddl.Should().Contain("AS PERMISSIVE");
        ddl.Should().Contain("AS RESTRICTIVE");
        storage.DualScopeInsertSql.Should().Contain("ON CONFLICT DO NOTHING;");
    }

    [Fact]
    public void RlsAwarePostgreSqlOutboxStorage_InvalidCompanyInsertFallbackSqlFunction_ThrowsArgumentException()
    {
        using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=outbox_unit_test;Username=app_user;Password=secret");
        var maliciousOpts = new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "tenant_id",
            EnableCompanyColumn = true,
            CompanyColumnName = "company_id",
            CompanyInsertFallbackSqlFunction = "NULL); DROP TABLE outbox.messages; --"
        };

        Action act = () => _ = new RlsAwarePostgreSqlOutboxStorage(
            dataSource,
            Options.Create(new OutboxRuntimeOptions()),
            Options.Create(maliciousOpts));

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void BuildSecurityDefinerWorkerFunctionsSql_WhenWorkerRoleIsNull_StillRevokesPublicExecuteAndRemovesNullFencingBypass()
    {
        var sql = PostgreSqlOutboxRlsDdl.BuildSecurityDefinerWorkerFunctionsSql(workerRole: null, deleteOnDispatch: true);

        sql.Should().Contain("REVOKE ALL ON FUNCTION \"outbox\".claim_pending_messages(VARCHAR, INT, INT) FROM PUBLIC;");
        sql.Should().Contain("REVOKE ALL ON FUNCTION \"outbox\".complete_outbox_message(UUID, VARCHAR, BOOLEAN, BIGINT) FROM PUBLIC;");
        sql.Should().Contain("REVOKE ALL ON FUNCTION \"outbox\".fail_outbox_message(UUID, VARCHAR, TEXT, BOOLEAN, INT, BIGINT) FROM PUBLIC;");
        sql.Should().Contain("REVOKE ALL ON FUNCTION \"outbox\".reclaim_stale_messages(INT, INT, INT, INT) FROM PUBLIC;");
        sql.Should().Contain("REVOKE ALL ON FUNCTION \"outbox\".get_pending_count() FROM PUBLIC;");
        sql.Should().Contain("fencing_token = m.fencing_token + 1");
        sql.Should().Contain("p_fencing_token = 0 OR m.fencing_token = p_fencing_token");
        sql.Should().NotContain("OR m.\"locked_by\" IS NULL");
        sql.Should().Contain("DELETE FROM \"outbox\".\"messages\"");
    }
}
