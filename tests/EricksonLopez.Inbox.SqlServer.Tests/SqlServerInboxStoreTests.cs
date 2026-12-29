// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.SqlServer.Tests;

[Trait("Category", "Unit")]
public sealed class SqlServerInboxStoreTests
{
    [Fact]
    public void Options_Defaults_MatchExpectedValues()
    {
        var options = new SqlServerInboxOptions();
        options.ConnectionString.Should().BeNull();
        options.SchemaName.Should().Be("dbo");
        options.TableName.Should().Be("inbox_messages");
    }

    [Fact]
    public void Constructors_NullGuards_ThrowArgumentNullException()
    {
        Action nullOptions = () => _ = new SqlServerInboxStore((SqlServerInboxOptions)null!);
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action nullFactory = () => _ = new SqlServerInboxStore((Func<SqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var defaultStore = new SqlServerInboxStore();
        defaultStore.Should().NotBeNull();
    }

    [Theory]
    [InlineData("", "inbox_messages")]
    [InlineData("   ", "inbox_messages")]
    [InlineData("dbo;DROP", "inbox_messages")]
    [InlineData("dbo", "inbox-messages")]
    [InlineData("dbo", "inbox]messages")]
    public void Constructor_InvalidSqlIdentifiers_ThrowsArgumentException(string schema, string table)
    {
        Action act = () => _ = new SqlServerInboxStore(new SqlServerInboxOptions
        {
            SchemaName = schema,
            TableName = table
        });

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void CompiledSqlAndDdl_ContainTwoPhaseUpdlockHoldlockStatements()
    {
        var store = new SqlServerInboxStore(new SqlServerInboxOptions
        {
            SchemaName = "sales",
            TableName = "consumer_inbox"
        });

        store.ClaimSql.Should().Contain("UPDATE [sales].[consumer_inbox] WITH (UPDLOCK, HOLDLOCK)");
        store.ClaimSql.Should().Contain("[locked_until] <= @Now");
        store.ClaimSql.Should().Contain("CASE WHEN [status] = 1 THEN 2 ELSE 1 END");
        store.ClaimSql.Should().Contain("INSERT INTO [sales].[consumer_inbox]");

        store.CompleteSql.Should().Contain("UPDATE [sales].[consumer_inbox]");
        store.CompleteSql.Should().Contain("SET [status] = 1");
        store.CompleteSql.Should().Contain("AND [status] = 0");

        store.ReleaseSql.Should().Contain("DELETE FROM [sales].[consumer_inbox]");
        store.ReleaseSql.Should().Contain("AND [status] = 0");

        store.ExistsSql.Should().Contain("AND [status] = 1");

        store.PurgeSql.Should().Contain("DELETE TOP (5000)");
        store.PurgeSql.Should().Contain("WHERE [status] = 1");
        store.PurgeSql.Should().Contain("AND [processed_at] < @OlderThan");

        var ddl = store.BuildTableDdl();
        ddl.Should().Contain("CREATE TABLE [sales].[consumer_inbox]");
        ddl.Should().Contain("[message_id] NVARCHAR(256) NOT NULL");
        ddl.Should().Contain("[status] SMALLINT NOT NULL");
        ddl.Should().Contain("[locked_until] DATETIMEOFFSET NULL");
        ddl.Should().Contain("WHERE [status] = 1");
    }

    [Fact]
    public async Task Methods_ValidateInputsMissingConnectionsAndIncompatibleTransactionContexts()
    {
        var store = new SqlServerInboxStore(new SqlServerInboxOptions());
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

        var nullFactoryStore = new SqlServerInboxStore(() => null!);
        Func<Task> nullFactoryCall = async () => await nullFactoryStore.HasBeenProcessedAsync("msg", "consumer");
        await nullFactoryCall.Should().ThrowAsync<InvalidOperationException>();

        var wrongTx = new DbInboxTransactionContext(Substitute.For<DbConnection>(), Substitute.For<DbTransaction>());
        Func<Task> badTxClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1), wrongTx);
        await badTxClaim.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ServiceCollectionExtensions_RegisterStoreAcrossAllOverloads()
    {
        Action nullServices1 = () => ((IServiceCollection)null!).AddSqlServerInbox();
        nullServices1.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action nullServices2 = () => ((IServiceCollection)null!).AddSqlServerInbox("Server=.;Database=test;");
        nullServices2.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action emptyConnStr = () => new ServiceCollection().AddSqlServerInbox(" ");
        emptyConnStr.Should().Throw<ArgumentException>();

        Action nullFactory = () => new ServiceCollection().AddSqlServerInbox((Func<IServiceProvider, SqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var s1 = new ServiceCollection();
        s1.AddSqlServerInbox();
        using var sp1 = s1.BuildServiceProvider();
        sp1.GetRequiredService<IInboxStore>().Should().BeOfType<SqlServerInboxStore>();

        var s2 = new ServiceCollection();
        s2.AddSqlServerInbox("Server=localhost;Database=inbox;Trusted_Connection=True;", o => o.SchemaName = "custom");
        using var sp2 = s2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<SqlServerInboxStore>();
        sp2.GetRequiredService<IOptions<SqlServerInboxOptions>>().Value.SchemaName.Should().Be("custom");

        var s3 = new ServiceCollection();
        s3.AddSqlServerInbox(_ => new SqlConnection(), o => o.TableName = "custom_table");
        using var sp3 = s3.BuildServiceProvider();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<SqlServerInboxStore>();
        sp3.GetRequiredService<IOptions<SqlServerInboxOptions>>().Value.TableName.Should().Be("custom_table");
    }
}
