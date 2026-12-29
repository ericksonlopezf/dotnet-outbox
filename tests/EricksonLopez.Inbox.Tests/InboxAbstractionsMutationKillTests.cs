// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Xunit;

namespace EricksonLopez.Inbox.Tests;

public sealed class InboxAbstractionsMutationKillTests
{
    private sealed class FakeDbConnection : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get; set; } = string.Empty;
        public override string Database => "fake";
        public override string DataSource => "fake";
        public override string ServerVersion => "1.0";
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new FakeDbTransaction(this);
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class FakeDbTransaction : DbTransaction
    {
        private readonly DbConnection? _connection;
        public FakeDbTransaction(DbConnection? connection) => _connection = connection;
        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;
        protected override DbConnection? DbConnection => _connection;
        public override void Commit() { }
        public override void Rollback() { }
    }

    [Fact]
    public void InboxConsumerAttribute_Constructors_SetPropertiesAndValidateAlias()
    {
        var def = new InboxConsumerAttribute();
        def.EventAlias.Should().BeEmpty();
        def.MaxAgeMinutes.Should().Be(0);

        var named = new InboxConsumerAttribute("order.created");
        named.EventAlias.Should().Be("order.created");
        named.MaxAgeMinutes.Should().Be(0);

        var aged = new InboxConsumerAttribute("order.created", 45);
        aged.EventAlias.Should().Be("order.created");
        aged.MaxAgeMinutes.Should().Be(45);

        Action nullAlias = () => _ = new InboxConsumerAttribute(null!);
        Action blankAlias = () => _ = new InboxConsumerAttribute("   ");
        nullAlias.Should().Throw<ArgumentException>().Which.Message.Should().NotBeNullOrWhiteSpace();
        blankAlias.Should().Throw<ArgumentException>().Which.Message.Should().NotBeNullOrWhiteSpace();
    }

    [Fact]
    public void InboxMessageInProgressException_Constructors_AssignPropertiesAndFallbackToEmpty()
    {
        var ex1 = new InboxMessageInProgressException("msg-1", "OrdersHandler");
        ex1.MessageId.Should().Be("msg-1");
        ex1.ConsumerName.Should().Be("OrdersHandler");
        ex1.Message.Should().Contain("msg-1").And.Contain("OrdersHandler");

        var exNull1 = new InboxMessageInProgressException(null!, null!);
        exNull1.MessageId.Should().BeEmpty();
        exNull1.ConsumerName.Should().BeEmpty();

        var inner = new InvalidOperationException("inner");
        var ex2 = new InboxMessageInProgressException("msg-2", "BillingsHandler", "custom", inner);
        ex2.MessageId.Should().Be("msg-2");
        ex2.ConsumerName.Should().Be("BillingsHandler");
        ex2.Message.Should().Be("custom");
        ex2.InnerException.Should().BeSameAs(inner);

        var exNull2 = new InboxMessageInProgressException(null!, null!, "custom");
        exNull2.MessageId.Should().BeEmpty();
        exNull2.ConsumerName.Should().BeEmpty();
    }

    [Fact]
    public void DbInboxTransactionContext_Constructors_AssignPropertiesAndValidateNulls()
    {
        using var conn = new FakeDbConnection();
        using var tx = new FakeDbTransaction(conn);

        var ctx1 = new DbInboxTransactionContext(conn, tx);
        ctx1.Connection.Should().BeSameAs(conn);
        ctx1.Transaction.Should().BeSameAs(tx);
        ((IInboxTransactionContext)ctx1).Connection.Should().BeSameAs(conn);
        ((IInboxTransactionContext)ctx1).Transaction.Should().BeSameAs(tx);

        var ctx2 = new DbInboxTransactionContext(tx);
        ctx2.Connection.Should().BeSameAs(conn);
        ctx2.Transaction.Should().BeSameAs(tx);

        Action nullConn = () => _ = new DbInboxTransactionContext(null!, tx);
        Action nullTx1 = () => _ = new DbInboxTransactionContext(conn, null!);
        Action nullTx2 = () => _ = new DbInboxTransactionContext(null!);
        using var detachedTx = new FakeDbTransaction(null);
        Action detached = () => _ = new DbInboxTransactionContext(detachedTx);

        nullConn.Should().Throw<ArgumentNullException>();
        nullTx1.Should().Throw<ArgumentNullException>();
        nullTx2.Should().Throw<ArgumentNullException>();
        detached.Should().Throw<InvalidOperationException>().Which.Message.Should().NotBeNullOrWhiteSpace();
    }
}
