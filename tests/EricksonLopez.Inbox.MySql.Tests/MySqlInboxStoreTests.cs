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

namespace EricksonLopez.Inbox.MySql.Tests;

[Trait("Category", "Unit")]
public sealed class MySqlInboxStoreTests
{
    [Fact]
    public void Options_Defaults_MatchExpectedValues()
    {
        var options = new MySqlInboxOptions();
        options.ConnectionString.Should().BeNull();
        options.SchemaName.Should().BeNull();
        options.TableName.Should().Be("inbox_messages");
    }

    [Fact]
    public void Constructors_NullGuards_ThrowArgumentNullException()
    {
        Action nullOptions = () => _ = new MySqlInboxStore((MySqlInboxOptions)null!);
        nullOptions.Should().Throw<ArgumentNullException>().WithParameterName("options");

        Action nullFactory = () => _ = new MySqlInboxStore((Func<MySqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var defaultStore = new MySqlInboxStore();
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
        Action act = () => _ = new MySqlInboxStore(new MySqlInboxOptions
        {
            SchemaName = schema,
            TableName = table
        });

        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void CompiledSqlAndDdl_SupportUnqualifiedAndSchemaQualifiedTables()
    {
        var unqualified = new MySqlInboxStore(new MySqlInboxOptions { TableName = "inbox_messages" });
        unqualified.InsertIgnoreSql.Should().Contain("INSERT IGNORE INTO `inbox_messages`");

        var store = new MySqlInboxStore(new MySqlInboxOptions
        {
            SchemaName = "billing",
            TableName = "consumer_inbox"
        });

        store.InsertIgnoreSql.Should().Contain("INSERT IGNORE INTO `billing`.`consumer_inbox`");
        store.StealLeaseSql.Should().Contain("UPDATE `billing`.`consumer_inbox`");
        store.StealLeaseSql.Should().Contain("`locked_until` <= @Now");
        store.CompleteSql.Should().Contain("SET `status` = 1");
        store.CompleteSql.Should().Contain("AND `status` = 0");
        store.ReleaseSql.Should().Contain("DELETE FROM `billing`.`consumer_inbox`");
        store.ReleaseSql.Should().Contain("AND `status` = 0");
        store.ExistsSql.Should().Contain("AND `status` = 1");
        store.PurgeSql.Should().Contain("WHERE `status` = 1");
        store.PurgeSql.Should().Contain("LIMIT 5000");

        var ddl = store.BuildTableDdl();
        ddl.Should().Contain("CREATE TABLE IF NOT EXISTS `billing`.`consumer_inbox`");
        ddl.Should().Contain("`status` SMALLINT NOT NULL DEFAULT 0");
        ddl.Should().Contain("`locked_until` DATETIME(6) NULL");
        ddl.Should().Contain("ENGINE=InnoDB");
    }

    [Fact]
    public async Task Methods_ValidateInputsMissingConnectionsAndIncompatibleTransactionContexts()
    {
        var store = new MySqlInboxStore(new MySqlInboxOptions());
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

        var nullFactoryStore = new MySqlInboxStore(() => null!);
        Func<Task> nullFactoryCall = async () => await nullFactoryStore.HasBeenProcessedAsync("msg", "consumer");
        await nullFactoryCall.Should().ThrowAsync<InvalidOperationException>();

        var wrongTx = new DbInboxTransactionContext(Substitute.For<DbConnection>(), Substitute.For<DbTransaction>());
        Func<Task> badTxClaim = async () => await store.TryClaimAsync(new InboxEntry("msg", "consumer", now), TimeSpan.FromMinutes(1), wrongTx);
        await badTxClaim.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ServiceCollectionExtensions_RegisterStoreAcrossAllOverloads()
    {
        Action nullServices1 = () => ((IServiceCollection)null!).AddMySqlInbox();
        nullServices1.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action nullServices2 = () => ((IServiceCollection)null!).AddMySqlInbox("Server=localhost;Database=test;");
        nullServices2.Should().Throw<ArgumentNullException>().WithParameterName("services");

        Action emptyConnStr = () => new ServiceCollection().AddMySqlInbox(" ");
        emptyConnStr.Should().Throw<ArgumentException>();

        Action nullFactory = () => new ServiceCollection().AddMySqlInbox((Func<IServiceProvider, MySqlConnection>)null!);
        nullFactory.Should().Throw<ArgumentNullException>().WithParameterName("connectionFactory");

        var s1 = new ServiceCollection();
        s1.AddMySqlInbox();
        using var sp1 = s1.BuildServiceProvider();
        sp1.GetRequiredService<IInboxStore>().Should().BeOfType<MySqlInboxStore>();

        var s2 = new ServiceCollection();
        s2.AddMySqlInbox("Server=localhost;Database=inbox;", o => o.SchemaName = "custom");
        using var sp2 = s2.BuildServiceProvider();
        sp2.GetRequiredService<IInboxStore>().Should().BeOfType<MySqlInboxStore>();
        sp2.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.SchemaName.Should().Be("custom");

        var s3 = new ServiceCollection();
        s3.AddMySqlInbox(_ => new MySqlConnection(), o => o.TableName = "custom_table");
        using var sp3 = s3.BuildServiceProvider();
        sp3.GetRequiredService<IInboxStore>().Should().BeOfType<MySqlInboxStore>();
        sp3.GetRequiredService<IOptions<MySqlInboxOptions>>().Value.TableName.Should().Be("custom_table");
    }
}
