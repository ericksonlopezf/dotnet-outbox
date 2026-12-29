// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Npgsql;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.PostgreSql.Tests;

[Trait("Category", "Unit")]
public sealed class PostgreSqlInboxStoreTests
{
    [Fact]
    public void Options_Defaults_MatchExpectedValues()
    {
        var options = new PostgreSqlInboxOptions();

        options.SchemaName.Should().Be("public");
        options.TableName.Should().Be("inbox_messages");
        options.QueueTableName.Should().BeNull();
        options.DeadLetterTableName.Should().Be("inbox_dlq");
        options.EnableRowLevelSecurity.Should().BeFalse();
        options.EnableTenantColumn.Should().BeFalse();
        options.TenantColumnName.Should().Be("tenant_id");
        options.EnableCompanyColumn.Should().BeFalse();
        options.CompanyColumnName.Should().Be("company_id");
        options.AmbientTenantIdResolver.Should().BeNull();
        options.AmbientCompanyIdResolver.Should().BeNull();
    }

    [Fact]
    public void Constructors_NullArguments_ThrowArgumentNullException()
    {
        Action act1 = () => _ = new PostgreSqlInboxStore((NpgsqlDataSource)null!);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("dataSource");

        Action act2 = () => _ = new PostgreSqlInboxStore((PostgreSqlInboxOptions)null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action act3 = () => _ = new PostgreSqlInboxDeadLetterStore((NpgsqlDataSource)null!);
        act3.Should().Throw<ArgumentNullException>().WithParameterName("dataSource");

        Action act4 = () => _ = new PostgreSqlInboxDeadLetterStore((PostgreSqlInboxOptions)null!);
        act4.Should().Throw<ArgumentNullException>().WithParameterName("options");
    }

    [Theory]
    [InlineData("", "inbox_messages", "tenant_id", "company_id")]
    [InlineData("   ", "inbox_messages", "tenant_id", "company_id")]
    [InlineData("public;DROP", "inbox_messages", "tenant_id", "company_id")]
    [InlineData("public", "inbox-messages", "tenant_id", "company_id")]
    [InlineData("public", "inbox_messages", "tenant;id", "company_id")]
    [InlineData("public", "inbox_messages", "tenant_id", "company\"id")]
    public void Constructor_InvalidSqlIdentifiers_ThrowsArgumentException(
        string schema,
        string table,
        string tenantCol,
        string companyCol)
    {
        var options = new PostgreSqlInboxOptions
        {
            SchemaName = schema,
            TableName = table,
            TenantColumnName = tenantCol,
            CompanyColumnName = companyCol
        };

        Action act = () => _ = new PostgreSqlInboxStore(options);
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void CompiledSqlStatements_UseTwoPhaseAtomicCteAndPartialStatusPredicates()
    {
        var store = new PostgreSqlInboxStore(new PostgreSqlInboxOptions
        {
            SchemaName = "core",
            TableName = "consumer_inbox",
            EnableTenantColumn = true,
            TenantColumnName = "org_tenant_id",
            EnableCompanyColumn = true,
            CompanyColumnName = "org_company_id"
        });

        store.ClaimSql.Should().Contain("WITH claimed AS");
        store.ClaimSql.Should().Contain("INSERT INTO \"core\".\"consumer_inbox\"");
        store.ClaimSql.Should().Contain("\"org_tenant_id\"");
        store.ClaimSql.Should().Contain("\"org_company_id\"");
        store.ClaimSql.Should().Contain("ON CONFLICT (message_id, consumer_name) DO UPDATE");
        store.ClaimSql.Should().Contain("locked_until = EXCLUDED.locked_until");
        store.ClaimSql.Should().Contain("WHERE \"core\".\"consumer_inbox\".status = 0");
        store.ClaimSql.Should().Contain("locked_until <= @Now");
        store.ClaimSql.Should().Contain("SELECT CASE WHEN existing.status = 1 THEN 2 ELSE 1 END");

        store.CompleteSql.Should().Contain("UPDATE \"core\".\"consumer_inbox\"");
        store.CompleteSql.Should().Contain("SET status = 1");
        store.CompleteSql.Should().Contain("locked_until = NULL");
        store.CompleteSql.Should().Contain("AND status = 0");

        store.ReleaseSql.Should().Contain("DELETE FROM \"core\".\"consumer_inbox\"");
        store.ReleaseSql.Should().Contain("AND status = 0");

        store.ExistsSql.Should().Contain("AND status = 1");

        store.PurgeSql.Should().Contain("SELECT ctid");
        store.PurgeSql.Should().Contain("WHERE status = 1");
        store.PurgeSql.Should().Contain("AND processed_at < @OlderThan");
    }

    [Fact]
    public void BuildTableDdl_WithAndWithoutRls_EmitsExpectedSchemaAndPolicy()
    {
        var nonRlsStore = new PostgreSqlInboxStore(new PostgreSqlInboxOptions
        {
            SchemaName = "app",
            TableName = "inbox_entries",
            EnableRowLevelSecurity = false
        });

        var basicDdl = nonRlsStore.BuildTableDdl();
        basicDdl.Should().Contain("message_id VARCHAR(256) NOT NULL");
        basicDdl.Should().Contain("consumer_name VARCHAR(256) NOT NULL");
        basicDdl.Should().Contain("status SMALLINT NOT NULL DEFAULT 0");
        basicDdl.Should().Contain("locked_until TIMESTAMPTZ NULL");
        basicDdl.Should().Contain("processed_at TIMESTAMPTZ NOT NULL");
        basicDdl.Should().Contain("PRIMARY KEY (message_id, consumer_name)");
        basicDdl.Should().Contain("(processed_at) WHERE status = 1");
        basicDdl.Should().NotContain("ROW LEVEL SECURITY");

        var rlsStore = new PostgreSqlInboxStore(new PostgreSqlInboxOptions
        {
            SchemaName = "app",
            TableName = "inbox_entries",
            EnableTenantColumn = true,
            EnableCompanyColumn = true,
            EnableRowLevelSecurity = true
        });

        var rlsDdl = rlsStore.BuildTableDdl();
        rlsDdl.Should().Contain("ENABLE ROW LEVEL SECURITY");
        rlsDdl.Should().Contain("FORCE ROW LEVEL SECURITY");
        rlsDdl.Should().Contain("CREATE POLICY \"p_inbox_entries_rls_isolation\"");
        rlsDdl.Should().Contain("app.current_tenant_id");
        rlsDdl.Should().Contain("app.current_company_id");

        var tenantOnlyDdl = PostgreSqlInboxStore.BuildRlsTableDdl("public", "inbox_messages", includeTenantColumn: true, includeCompanyColumn: false);
        tenantOnlyDdl.Should().Contain("app.current_tenant_id");
        tenantOnlyDdl.Should().NotContain("app.current_company_id");

        var companyOnlyDdl = PostgreSqlInboxStore.BuildRlsTableDdl("public", "inbox_messages", includeTenantColumn: false, includeCompanyColumn: true);
        companyOnlyDdl.Should().Contain("app.current_company_id");
        companyOnlyDdl.Should().NotContain("app.current_tenant_id");

        var plainRlsDdl = PostgreSqlInboxStore.BuildRlsTableDdl("public", "inbox_messages", includeTenantColumn: false, includeCompanyColumn: false);
        plainRlsDdl.Should().Contain("USING (true)");
    }

    [Fact]
    public async Task Methods_GuardAgainstInvalidInputsMissingDataSourceAndIncompatibleTransactions()
    {
        var store = new PostgreSqlInboxStore(new PostgreSqlInboxOptions());
        var now = DateTimeOffset.UtcNow;

        Func<Task> nullEntry = async () => await store.TryClaimAsync(null!, TimeSpan.FromMinutes(1));
        await nullEntry.Should().ThrowAsync<ArgumentNullException>().WithParameterName("entry");

        Func<Task> emptyMsg = async () => await store.TryClaimAsync(new InboxEntry(" ", "consumer", now), TimeSpan.FromMinutes(1));
        await emptyMsg.Should().ThrowAsync<ArgumentException>();

        Func<Task> emptyConsumer = async () => await store.TryClaimAsync(new InboxEntry("msg", "", now), TimeSpan.FromMinutes(1));
        await emptyConsumer.Should().ThrowAsync<ArgumentException>();

        Func<Task> zeroLease = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.Zero);
        await zeroLease.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("leaseDuration");

        Func<Task> noDataSourceClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1));
        await noDataSourceClaim.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noDataSourceComplete = async () => await store.CompleteAsync("msg", "consumer");
        await noDataSourceComplete.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noDataSourceRelease = async () => await store.ReleaseAsync("msg", "consumer");
        await noDataSourceRelease.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noDataSourceExists = async () => await store.HasBeenProcessedAsync("msg", "consumer");
        await noDataSourceExists.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noDataSourcePurge = async () => await store.PurgeExpiredEntriesAsync(now);
        await noDataSourcePurge.Should().ThrowAsync<InvalidOperationException>();

        var fakeConn = Substitute.For<DbConnection>();
        var fakeTx = Substitute.For<DbTransaction>();
        var wrongTxContext = new DbInboxTransactionContext(fakeConn, fakeTx);

        Func<Task> wrongTxClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1), wrongTxContext);
        await wrongTxClaim.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> wrongTxComplete = async () => await store.CompleteAsync("msg", "consumer", wrongTxContext);
        await wrongTxComplete.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> wrongTxRelease = async () => await store.ReleaseAsync("msg", "consumer", wrongTxContext);
        await wrongTxRelease.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void PostgreSqlInboxDeadLetterStore_ValidatesIdentifiers_And_BuildsAtomicReplaySql()
    {
        var options = new PostgreSqlInboxOptions
        {
            SchemaName = "core",
            TableName = "inbox_messages",
            DeadLetterTableName = "inbox_dlq",
            EnableCompanyColumn = true
        };

        var store = new PostgreSqlInboxDeadLetterStore(options);
        string sql = store.BuildReplaySingleSql();

        sql.Should().Contain("DELETE FROM \"core\".\"inbox_dlq\"");
        sql.Should().Contain("INSERT INTO \"core\".\"inbox_messages\"");
        sql.Should().Contain("ON CONFLICT (id) DO UPDATE");

        string ddl = PostgreSqlInboxDeadLetterStore.BuildRlsDeadLetterTableDdl("core", "inbox_dlq");
        ddl.Should().Contain("FORCE ROW LEVEL SECURITY");

        Action invalidAction = () => _ = new PostgreSqlInboxDeadLetterStore(new PostgreSqlInboxOptions
        {
            DeadLetterTableName = "inbox_dlq; DROP TABLE users;--"
        });
        invalidAction.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task AddPostgreSqlInbox_RegistersStoreDeadLetterStoreAndOptions()
    {
        Action nullAct = () => ((IServiceCollection)null!).AddPostgreSqlInbox();
        nullAct.Should().Throw<ArgumentNullException>().WithParameterName("services");

        await using var dataSource = NpgsqlDataSource.Create("Host=localhost;Database=test;Username=postgres;Password=postgres");

        var services = new ServiceCollection();
        services.AddSingleton(dataSource);
        services.AddPostgreSqlInbox(o =>
        {
            o.SchemaName = "app";
            o.TableName = "custom_inbox";
            o.EnableRowLevelSecurity = true;
        });

        using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<IInboxStore>();
        store.Should().BeOfType<PostgreSqlInboxStore>();
        sp.GetRequiredService<IInboxDeadLetterStore>().Should().BeOfType<PostgreSqlInboxDeadLetterStore>();

        var opts = sp.GetRequiredService<IOptions<PostgreSqlInboxOptions>>().Value;
        opts.SchemaName.Should().Be("app");
        opts.TableName.Should().Be("custom_inbox");
        opts.EnableRowLevelSecurity.Should().BeTrue();

        var defaultServices = new ServiceCollection();
        defaultServices.AddSingleton(dataSource);
        defaultServices.AddPostgreSqlInbox();
        using var defaultSp = defaultServices.BuildServiceProvider();
        defaultSp.GetRequiredService<IInboxStore>().Should().BeOfType<PostgreSqlInboxStore>();
    }
}
