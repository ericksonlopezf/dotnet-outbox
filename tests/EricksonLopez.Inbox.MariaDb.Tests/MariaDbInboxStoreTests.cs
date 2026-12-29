// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MySqlConnector;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.MariaDb.Tests;

[Trait("Category", "Unit")]
public sealed class MariaDbInboxStoreTests
{
    [Fact]
    public void Options_Defaults_MatchExpectedValues()
    {
        var options = new MariaDbInboxOptions();
        options.ConnectionString.Should().BeNull();
        options.SchemaName.Should().BeNull();
        options.TableName.Should().Be("inbox_messages");
    }

    [Fact]
    public void Constructors_NullGuards_ThrowArgumentNullException()
    {
        Action nullOptions = () => _ = new MariaDbInboxStore((MariaDbInboxOptions)null!);
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action nullFactory = () => _ = new MariaDbInboxStore((Func<MySqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var defaultStore = new MariaDbInboxStore();
        defaultStore.Should().NotBeNull();
    }

    [Theory]
    [InlineData("   ", "inbox_messages")]
    [InlineData("db;DROP", "inbox_messages")]
    [InlineData(null, "")]
    [InlineData(null, "inbox`messages")]
    [InlineData("app", "inbox-messages")]
    public void Constructor_InvalidSqlIdentifiers_ThrowsArgumentException(string? schema, string table)
    {
        Action act = () => _ = new MariaDbInboxStore(new MariaDbInboxOptions
        {
            SchemaName = schema,
            TableName = table
        });

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void CompiledSqlAndDdl_SupportUnqualifiedAndSchemaQualifiedTables()
    {
        var unqualified = new MariaDbInboxStore(new MariaDbInboxOptions { TableName = "inbox_messages" });
        unqualified.InsertIgnoreSql.Should().Contain("INSERT IGNORE INTO `inbox_messages`");

        var store = new MariaDbInboxStore(new MariaDbInboxOptions
        {
            SchemaName = "erp",
            TableName = "consumer_inbox"
        });

        store.InsertIgnoreSql.Should().Contain("INSERT IGNORE INTO `erp`.`consumer_inbox`");
        store.StealLeaseSql.Should().Contain("UPDATE `erp`.`consumer_inbox`");
        store.StealLeaseSql.Should().Contain("`locked_until` <= @Now");
        store.CompleteSql.Should().Contain("SET `status` = 1");
        store.CompleteSql.Should().Contain("AND `status` = 0");
        store.ReleaseSql.Should().Contain("DELETE FROM `erp`.`consumer_inbox`");
        store.ReleaseSql.Should().Contain("AND `status` = 0");
        store.ExistsSql.Should().Contain("AND `status` = 1");
        store.PurgeSql.Should().Contain("WHERE `status` = 1");
        store.PurgeSql.Should().Contain("LIMIT 5000");

        var ddl = store.BuildTableDdl();
        ddl.Should().Contain("CREATE TABLE IF NOT EXISTS `erp`.`consumer_inbox`");
        ddl.Should().Contain("`status` SMALLINT NOT NULL DEFAULT 0");
        ddl.Should().Contain("`locked_until` DATETIME(6) NULL");
        ddl.Should().Contain("ENGINE=InnoDB");
    }

    [Fact]
    public async Task Methods_ValidateInputsMissingConnectionsAndIncompatibleTransactionContexts()
    {
        var store = new MariaDbInboxStore(new MariaDbInboxOptions());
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

        var nullFactoryStore = new MariaDbInboxStore(() => null!);
        Func<Task> nullFactoryCall = async () => await nullFactoryStore.HasBeenProcessedAsync("msg", "consumer");
        await nullFactoryCall.Should().ThrowAsync<InvalidOperationException>();

        var wrongTx = new DbInboxTransactionContext(Substitute.For<DbConnection>(), Substitute.For<DbTransaction>());
        Func<Task> badTxClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1), wrongTx);
        await badTxClaim.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ServiceCollectionExtensions_RegisterStoreAcrossAllOverloads()
    {
        Action nullServices1 = () => ((IServiceCollection)null!).AddMariaDbInbox();
        nullServices1.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action nullServices2 = () => ((IServiceCollection)null!).AddMariaDbInbox("Server=localhost;Database=test;");
        nullServices2.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action emptyConnStr = () => new ServiceCollection().AddMariaDbInbox(" ");
        emptyConnStr.Should().Throw<ArgumentException>();

        Action nullFactory = () => new ServiceCollection().AddMariaDbInbox((Func<IServiceProvider, MySqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var s1 = new ServiceCollection();
        s1.AddMariaDbInbox();
        using var sp1 = s1.BuildServiceProvider();
        sp1.GetRequiredService<IInboxStore>().Should().BeOfType<MariaDbInboxStore>();

        var s2 = new ServiceCollection();
        s2.AddMariaDbInbox("Server=localhost;Database=inbox;", o => o.SchemaName = "custom");
        using var sp2 = s2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<MariaDbInboxStore>();
        sp2.GetRequiredService<IOptions<MariaDbInboxOptions>>().Value.SchemaName.Should().Be("custom");

        var s3 = new ServiceCollection();
        s3.AddMariaDbInbox(_ => new MySqlConnection(), o => o.TableName = "custom_table");
        using var sp3 = s3.BuildServiceProvider();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<MariaDbInboxStore>();
        sp3.GetRequiredService<IOptions<MariaDbInboxOptions>>().Value.TableName.Should().Be("custom_table");
    }
}
