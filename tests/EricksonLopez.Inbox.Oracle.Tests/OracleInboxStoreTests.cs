// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Oracle.ManagedDataAccess.Client;
using Xunit;

namespace EricksonLopez.Inbox.Oracle.Tests;

[Trait("Category", "Unit")]
public sealed class OracleInboxStoreTests
{
    [Fact]
    public void Options_Defaults_MatchExpectedValues()
    {
        var options = new OracleInboxOptions();
        options.ConnectionString.Should().BeNull();
        options.SchemaName.Should().BeNull();
        options.TableName.Should().Be("INBOX_MESSAGES");
    }

    [Fact]
    public void Constructors_NullGuards_ThrowArgumentNullException()
    {
        Action nullOptions = () => _ = new OracleInboxStore((OracleInboxOptions)null!);
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action nullFactory = () => _ = new OracleInboxStore((Func<OracleConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var defaultStore = new OracleInboxStore();
        defaultStore.Should().NotBeNull();
    }

    [Theory]
    [InlineData("   ", "INBOX_MESSAGES")]
    [InlineData("APP;DROP", "INBOX_MESSAGES")]
    [InlineData(null, "")]
    [InlineData(null, "INBOX\"MESSAGES")]
    [InlineData("APP", "INBOX-MESSAGES")]
    public void Constructor_InvalidSqlIdentifiers_ThrowsArgumentException(string? schema, string table)
    {
        Action act = () => _ = new OracleInboxStore(new OracleInboxOptions
        {
            SchemaName = schema,
            TableName = table
        });

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void CompiledSqlAndDdl_SupportUnqualifiedAndSchemaQualifiedTables()
    {
        var unqualified = new OracleInboxStore(new OracleInboxOptions { TableName = "inbox_messages" });
        unqualified.InsertSql.Should().Contain("INSERT INTO \"INBOX_MESSAGES\"");

        var store = new OracleInboxStore(new OracleInboxOptions
        {
            SchemaName = "finance",
            TableName = "consumer_inbox"
        });

        store.InsertSql.Should().Contain("INSERT INTO \"FINANCE\".\"CONSUMER_INBOX\"");
        store.InsertSql.Should().Contain("FROM DUAL");
        store.StealLeaseSql.Should().Contain("UPDATE \"FINANCE\".\"CONSUMER_INBOX\"");
        store.StealLeaseSql.Should().Contain("\"LOCKED_UNTIL\" <= :Now");
        store.CompleteSql.Should().Contain("SET \"STATUS\" = 1");
        store.CompleteSql.Should().Contain("AND \"STATUS\" = 0");
        store.ReleaseSql.Should().Contain("DELETE FROM \"FINANCE\".\"CONSUMER_INBOX\"");
        store.ReleaseSql.Should().Contain("AND \"STATUS\" = 0");
        store.ExistsSql.Should().Contain("AND \"STATUS\" = 1");
        store.PurgeSql.Should().Contain("WHERE \"STATUS\" = 1");
        store.PurgeSql.Should().Contain("FETCH FIRST 5000 ROWS ONLY");

        var ddl = store.BuildTableDdl();
        ddl.Should().Contain("CREATE TABLE \"FINANCE\".\"CONSUMER_INBOX\"");
        ddl.Should().Contain("\"STATUS\" NUMBER(5) DEFAULT 0 NOT NULL");
        ddl.Should().Contain("\"LOCKED_UNTIL\" TIMESTAMP WITH TIME ZONE NULL");
    }

    [Fact]
    public async Task Methods_ValidateInputsMissingConnectionsAndIncompatibleTransactionContexts()
    {
        var store = new OracleInboxStore(new OracleInboxOptions());
        var now = DateTimeOffset.UtcNow;

        Func<Task> nullEntry = async () => await store.TryClaimAsync(null!, TimeSpan.FromMinutes(1));
        await nullEntry.Should().ThrowAsync<ArgumentNullException>().WithParameterName("entry");

        Func<Task> blankMsg = async () => await store.TryClaimAsync(new InboxEntry("", "consumer", now), TimeSpan.FromMinutes(1));
        await blankMsg.Should().ThrowAsync<ArgumentException>();

        Func<Task> blankConsumer = async () => await store.TryClaimAsync(new InboxEntry("msg", " ", now), TimeSpan.FromMinutes(1));
        await blankConsumer.Should().ThrowAsync<ArgumentException>();

        Func<Task> zeroLease = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.Zero);
        await zeroLease.Should().ThrowAsync<ArgumentOutOfRangeException>().WithParameterName("leaseDuration");

        Func<Task> noConnClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1));
        await noConnClaim.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noConnComplete = async () => await store.CompleteAsync("msg", "consumer");
        await noConnComplete.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noConnRelease = async () => await store.ReleaseAsync("msg", "consumer");
        await noConnRelease.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noConnExists = async () => await store.HasBeenProcessedAsync("msg", "consumer");
        await noConnExists.Should().ThrowAsync<InvalidOperationException>();

        Func<Task> noConnPurge = async () => await store.PurgeExpiredEntriesAsync(now);
        await noConnPurge.Should().ThrowAsync<InvalidOperationException>();

        var nullFactoryStore = new OracleInboxStore(() => null!);
        Func<Task> nullFactoryCall = async () => await nullFactoryStore.HasBeenProcessedAsync("msg", "consumer");
        await nullFactoryCall.Should().ThrowAsync<InvalidOperationException>();

        var wrongTx = new DbInboxTransactionContext(Substitute.For<DbConnection>(), Substitute.For<DbTransaction>());
        Func<Task> badTxClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1), wrongTx);
        await badTxClaim.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ServiceCollectionExtensions_RegisterStoreAcrossAllOverloads()
    {
        Action nullServices1 = () => ((IServiceCollection)null!).AddOracleInbox();
        nullServices1.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action nullServices2 = () => ((IServiceCollection)null!).AddOracleInbox("Data Source=localhost:1521/FREEPDB1;");
        nullServices2.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action emptyConnStr = () => new ServiceCollection().AddOracleInbox(" ");
        emptyConnStr.Should().Throw<ArgumentException>();

        Action nullFactory = () => new ServiceCollection().AddOracleInbox((Func<IServiceProvider, OracleConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var s1 = new ServiceCollection();
        s1.AddOracleInbox();
        using var sp1 = s1.BuildServiceProvider();
        sp1.GetRequiredService<IInboxStore>().Should().BeOfType<OracleInboxStore>();

        var s2 = new ServiceCollection();
        s2.AddOracleInbox("Data Source=localhost:1521/FREEPDB1;", o => o.SchemaName = "APP");
        using var sp2 = s2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<OracleInboxStore>();
        sp2.GetRequiredService<IOptions<OracleInboxOptions>>().Value.SchemaName.Should().Be("APP");

        var s3 = new ServiceCollection();
        s3.AddOracleInbox(_ => new OracleConnection(), o => o.TableName = "CUSTOM_INBOX");
        using var sp3 = s3.BuildServiceProvider();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<OracleInboxStore>();
        sp3.GetRequiredService<IOptions<OracleInboxOptions>>().Value.TableName.Should().Be("CUSTOM_INBOX");
    }
}
