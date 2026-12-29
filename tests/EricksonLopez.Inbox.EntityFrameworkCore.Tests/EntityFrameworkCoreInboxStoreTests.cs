// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.EntityFrameworkCore.Tests;

[Trait("Category", "Unit")]
public sealed class EntityFrameworkCoreInboxStoreTests
{
    public sealed class TestInboxDbContext : DbContext
    {
        private readonly string _tableName;
        private readonly string? _schema;

        public TestInboxDbContext(DbContextOptions<TestInboxDbContext> options)
            : this(options, "inbox_messages", null)
        {
        }

        public TestInboxDbContext(DbContextOptions<TestInboxDbContext> options, string tableName, string? schema = null)
            : base(options)
        {
            _tableName = tableName;
            _schema = schema;
        }

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.MapInboxEntries(_tableName, _schema);
        }
    }

    private static string CreateSharedMemoryConnectionString() =>
        $"Data Source=file:inbox_ef_{Guid.NewGuid():N}?mode=memory&cache=shared";

    private static async Task<ServiceProvider> BuildSqliteServiceProviderAsync(
        string connectionString,
        FakeTimeProvider? fakeTime = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        if (fakeTime is not null)
        {
            services.AddSingleton<TimeProvider>(fakeTime);
        }

        services.AddDbContext<TestInboxDbContext>(o => o.UseSqlite(connectionString));
        services.AddInbox(o => o.ClaimLeaseDuration = TimeSpan.FromMinutes(5));
        services.AddEntityFrameworkCoreInbox<TestInboxDbContext>();

        var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TestInboxDbContext>();
        await db.Database.EnsureCreatedAsync();
        return sp;
    }

    [Fact]
    public void Constructors_MapInboxEntries_And_ServiceExtensions_ValidateGuards()
    {
        Action nullSp = () => _ = new EntityFrameworkCoreInboxStore<TestInboxDbContext>((IServiceProvider)null!);
        nullSp.Should().Throw<ArgumentNullException>().WithParameterName("serviceProvider");

        Action nullDb = () => _ = new EntityFrameworkCoreInboxStore<TestInboxDbContext>((TestInboxDbContext)null!);
        nullDb.Should().Throw<ArgumentNullException>().WithParameterName("dbContext");

        Action nullServices = () => ((IServiceCollection)null!).AddEntityFrameworkCoreInbox<TestInboxDbContext>();
        nullServices.Should().Throw<ArgumentNullException>().WithParameterName("services")
            .Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");

        Action nullModelBuilder = () => ((ModelBuilder)null!).MapInboxEntries();
        nullModelBuilder.Should().Throw<ArgumentNullException>().WithParameterName("modelBuilder");

        var mb = new ModelBuilder();
        Action badTable = () => mb.MapInboxEntries("inbox;DROP");
        badTable.Should().Throw<ArgumentException>();

        Action badSchema = () => mb.MapInboxEntries("inbox_messages", "bad-schema");
        badSchema.Should().Throw<ArgumentException>();

        mb.MapInboxEntries("custom_inbox", "app_schema").Should().BeSameAs(mb);
    }

    [Fact]
    public async Task LiveEfCoreSqlite_ScenarioA_Claimed_Then_CompleteAsync_Then_AlreadyCompleted()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        await using var sp = await BuildSqliteServiceProviderAsync(cs, fakeTime);
        var store = sp.GetRequiredService<IInboxStore>();

        var claim = await store.TryClaimAsync(
            new InboxEntry("ef-a-1", "OrdersConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5));
        claim.Should().Be(InboxClaimResult.Claimed);
        (await store.HasBeenProcessedAsync("ef-a-1", "OrdersConsumer")).Should().BeFalse();

        (await store.CompleteAsync("ef-a-1", "OrdersConsumer")).Should().BeTrue();
        (await store.CompleteAsync("ef-a-1", "OrdersConsumer")).Should().BeFalse();
        (await store.HasBeenProcessedAsync("ef-a-1", "OrdersConsumer")).Should().BeTrue();

        // ReleaseAsync must never delete Completed entries
        (await store.ReleaseAsync("ef-a-1", "OrdersConsumer")).Should().BeFalse();

        fakeTime.Advance(TimeSpan.FromHours(4));
        var dup = await store.TryClaimAsync(
            new InboxEntry("ef-a-1", "OrdersConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5));
        dup.Should().Be(InboxClaimResult.AlreadyCompleted);
    }

    [Fact]
    public async Task LiveEfCoreSqlite_ScenarioB_ConcurrentDeliveryWhileLeaseActive_ReturnsAlreadyInProgress()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        await using var sp = await BuildSqliteServiceProviderAsync(cs, fakeTime);
        var store = sp.GetRequiredService<IInboxStore>();
        var filter = sp.GetRequiredService<IInboxConsumerFilter>();

        var worker1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishWorker1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker1 = filter.ExecuteIdempotentlyAsync(
            "ef-b-1",
            "BillingConsumer",
            async _ =>
            {
                worker1Entered.TrySetResult();
                await finishWorker1.Task;
            }).AsTask();

        await worker1Entered.Task;
        fakeTime.Advance(TimeSpan.FromMinutes(2));

        var direct = await store.TryClaimAsync(
            new InboxEntry("ef-b-1", "BillingConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5));
        direct.Should().Be(InboxClaimResult.AlreadyInProgress);

        Func<Task> worker2 = async () => await filter.ExecuteIdempotentlyAsync(
            "ef-b-1",
            "BillingConsumer",
            _ => ValueTask.CompletedTask);
        await worker2.Should().ThrowAsync<InboxMessageInProgressException>();

        finishWorker1.TrySetResult();
        (await worker1).Should().BeTrue();
    }

    [Fact]
    public async Task LiveEfCoreSqlite_ScenarioC_ExpiredLeaseSteal_ReturnsClaimed()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        await using var sp = await BuildSqliteServiceProviderAsync(cs, fakeTime);
        var store = sp.GetRequiredService<IInboxStore>();
        var lease = TimeSpan.FromMinutes(5);

        (await store.TryClaimAsync(new InboxEntry("ef-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease))
            .Should().Be(InboxClaimResult.Claimed);

        fakeTime.Advance(TimeSpan.FromMinutes(4));
        (await store.TryClaimAsync(new InboxEntry("ef-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease))
            .Should().Be(InboxClaimResult.AlreadyInProgress);

        // Advance past 5m lease -> lease stolen -> Claimed
        fakeTime.Advance(TimeSpan.FromMinutes(2));
        (await store.TryClaimAsync(new InboxEntry("ef-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease))
            .Should().Be(InboxClaimResult.Claimed);

        // Fresh lease is now active
        fakeTime.Advance(TimeSpan.FromMinutes(1));
        (await store.TryClaimAsync(new InboxEntry("ef-c-1", "InventoryConsumer", fakeTime.GetUtcNow()), lease))
            .Should().Be(InboxClaimResult.AlreadyInProgress);
    }

    [Fact]
    public async Task LiveEfCoreSqlite_ScenarioD_HandlerException_ReleasesClaim_AndImmediateRetrySucceeds()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        await using var sp = await BuildSqliteServiceProviderAsync(cs, fakeTime);
        var filter = sp.GetRequiredService<IInboxConsumerFilter>();
        var store = sp.GetRequiredService<IInboxStore>();

        int attempts = 0;
        Func<Task> firstAttempt = async () => await filter.ExecuteIdempotentlyAsync(
            "ef-d-1",
            "ShippingConsumer",
            _ =>
            {
                attempts++;
                throw new InvalidOperationException("transient error");
            });

        await firstAttempt.Should().ThrowAsync<InvalidOperationException>();
        attempts.Should().Be(1);

        var secondAttempt = await filter.ExecuteIdempotentlyAsync(
            "ef-d-1",
            "ShippingConsumer",
            _ =>
            {
                attempts++;
                return ValueTask.CompletedTask;
            });

        secondAttempt.Should().BeTrue();
        attempts.Should().Be(2);
        (await store.HasBeenProcessedAsync("ef-d-1", "ShippingConsumer")).Should().BeTrue();
    }

    [Fact]
    public async Task LiveEfCoreSqlite_ScenarioE_SharedDbTransactionRollback_RollsBackBothClaimAndCompletion()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero));
        await using var sp = await BuildSqliteServiceProviderAsync(cs, fakeTime);
        var store = sp.GetRequiredService<IInboxStore>();

        // 1. Test via DbContext.Database.BeginTransactionAsync().GetDbTransaction().ToInboxContext()
        await using (var scope = sp.CreateAsyncScope())
        {
            var appDb = scope.ServiceProvider.GetRequiredService<TestInboxDbContext>();
            await using var efTx = await appDb.Database.BeginTransactionAsync();
            var txCtx = efTx.GetDbTransaction().ToInboxContext();

            var claimed = await store.TryClaimAsync(
                new InboxEntry("ef-e-1", "TransactionalConsumer", fakeTime.GetUtcNow()),
                TimeSpan.FromMinutes(5),
                txCtx);
            claimed.Should().Be(InboxClaimResult.Claimed);

            var completed = await store.CompleteAsync("ef-e-1", "TransactionalConsumer", txCtx);
            completed.Should().BeTrue();

            await efTx.RollbackAsync();
        }

        (await store.HasBeenProcessedAsync("ef-e-1", "TransactionalConsumer")).Should().BeFalse();
        (await store.TryClaimAsync(
            new InboxEntry("ef-e-1", "TransactionalConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);

        // 2. Also test via standalone ADO.NET SqliteTransaction + direct DbContext constructor
        var directOpts = new DbContextOptionsBuilder<TestInboxDbContext>().UseSqlite(cs).Options;
        await using var directDb = new TestInboxDbContext(directOpts);
        var directStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(directDb, fakeTime);

        await using (var rawConn = new SqliteConnection(cs))
        {
            await rawConn.OpenAsync();
            await using var rawTx = await rawConn.BeginTransactionAsync();
            var rawTxCtx = rawTx.ToInboxContext();

            (await directStore.TryClaimAsync(
                new InboxEntry("ef-e-2", "RawTxConsumer", fakeTime.GetUtcNow()),
                TimeSpan.FromMinutes(5),
                rawTxCtx)).Should().Be(InboxClaimResult.Claimed);
            (await directStore.CompleteAsync("ef-e-2", "RawTxConsumer", rawTxCtx)).Should().BeTrue();

            await rawTx.RollbackAsync();
        }

        (await store.HasBeenProcessedAsync("ef-e-2", "RawTxConsumer")).Should().BeFalse();
        (await store.TryClaimAsync(
            new InboxEntry("ef-e-2", "RawTxConsumer", fakeTime.GetUtcNow()),
            TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
    }

    [Fact]
    public async Task LiveEfCoreSqlite_And_InMemoryProvider_PurgeExpiredEntries_And_ValidateErrors()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        await using var sp = await BuildSqliteServiceProviderAsync(cs);
        var store = sp.GetRequiredService<IInboxStore>();
        var cutoff = new DateTimeOffset(2026, 12, 14, 10, 0, 0, TimeSpan.Zero);

        await store.TryClaimAsync(new InboxEntry("old-done", "c1", cutoff.AddMinutes(-5)), TimeSpan.FromMinutes(5));
        await store.CompleteAsync("old-done", "c1");
        await store.TryClaimAsync(new InboxEntry("old-active", "c1", cutoff.AddMinutes(-5)), TimeSpan.FromMinutes(5));
        await store.TryClaimAsync(new InboxEntry("new-done", "c1", cutoff.AddMinutes(5)), TimeSpan.FromMinutes(5));
        await store.CompleteAsync("new-done", "c1");

        (await store.PurgeExpiredEntriesAsync(cutoff)).Should().Be(1);
        (await store.HasBeenProcessedAsync("old-done", "c1")).Should().BeFalse();
        (await store.HasBeenProcessedAsync("new-done", "c1")).Should().BeTrue();
        (await store.CompleteAsync("old-active", "c1")).Should().BeTrue();

        // Also exercise non-SQLite EF Core provider path (InMemory) + error guards
        var inMemOpts = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseInMemoryDatabase(Guid.NewGuid().ToString("N"))
            .Options;
        await using var inMemDb = new TestInboxDbContext(inMemOpts);
        var inMemStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(inMemDb);

        await inMemStore.TryClaimAsync(new InboxEntry("im-1", "c1", cutoff.AddMinutes(-1)), TimeSpan.FromMinutes(5));
        await inMemStore.CompleteAsync("im-1", "c1");
        (await inMemStore.PurgeExpiredEntriesAsync(cutoff)).Should().Be(1);
        (await inMemStore.PurgeExpiredEntriesAsync(cutoff)).Should().Be(0);

        Func<Task> badLease = async () => await inMemStore.TryClaimAsync(new InboxEntry("im-2", "c1", cutoff), TimeSpan.Zero);
        (await badLease.Should().ThrowAsync<ArgumentOutOfRangeException>()).Which.Message.Should().Contain("strictly greater than TimeSpan.Zero");

        var fakeRelTx = Substitute.For<IRelationalInboxTransactionContext>();
        var fakeConn = Substitute.For<DbConnection>();
        var fakeDbTx = Substitute.For<DbTransaction>();
        fakeDbTx.Connection.Returns(fakeConn);
        fakeRelTx.Connection.Returns(fakeConn);
        fakeRelTx.Transaction.Returns(fakeDbTx);

        Func<Task> nonRelEnlist = async () => await inMemStore.CompleteAsync("im-2", "c1", fakeRelTx);
        (await nonRelEnlist.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("non-relational");
    }

    [Fact]
    public async Task ModelBuilderAndEntityDefaultsAndServiceGuards_KillAllModelAndGuardMutants()
    {
        var defaults = new InboxEntryEntity();
        defaults.MessageId.Should().Be(string.Empty);
        defaults.ConsumerName.Should().Be(string.Empty);

        Action nullServices = () => ((IServiceCollection)null!).AddEntityFrameworkCoreInbox<TestInboxDbContext>();
        nullServices.Should().Throw<ArgumentNullException>().WithParameterName("services")
            .Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");

        Action badSchema = () =>
        {
            var mb = new ModelBuilder(new Microsoft.EntityFrameworkCore.Metadata.Conventions.ConventionSet());
            mb.MapInboxEntries("inbox_messages", "bad;schema");
        };
        badSchema.Should().Throw<ArgumentException>().WithMessage("*Invalid SQL identifier*");

        var mbNoSchema = new ModelBuilder(new Microsoft.EntityFrameworkCore.Metadata.Conventions.ConventionSet());
        mbNoSchema.MapInboxEntries("custom_inbox", "");
        var et = mbNoSchema.Model.FindEntityType(typeof(InboxEntryEntity))!;
        et.GetTableName().Should().Be("custom_inbox");
        et.GetSchema().Should().BeNull();

        var mbWithSchema = new ModelBuilder(new Microsoft.EntityFrameworkCore.Metadata.Conventions.ConventionSet());
        mbWithSchema.MapInboxEntries("custom_inbox", "audit");
        var etSchema = mbWithSchema.Model.FindEntityType(typeof(InboxEntryEntity))!;
        etSchema.GetTableName().Should().Be("custom_inbox");
        etSchema.GetSchema().Should().Be("audit");
        etSchema.FindPrimaryKey()!.Properties.Select(p => p.Name).Should().Equal("MessageId", "ConsumerName");

        var msgProp = etSchema.FindProperty(nameof(InboxEntryEntity.MessageId))!;
        msgProp.GetColumnName().Should().Be("message_id");
        msgProp.GetMaxLength().Should().Be(256);
        msgProp.IsNullable.Should().BeFalse();

        var consumerProp = etSchema.FindProperty(nameof(InboxEntryEntity.ConsumerName))!;
        consumerProp.GetColumnName().Should().Be("consumer_name");
        consumerProp.GetMaxLength().Should().Be(256);
        consumerProp.IsNullable.Should().BeFalse();

        var statusProp = etSchema.FindProperty(nameof(InboxEntryEntity.Status))!;
        statusProp.GetColumnName().Should().Be("status");
        statusProp.IsConcurrencyToken.Should().BeTrue();
        statusProp.IsNullable.Should().BeFalse();

        var lockProp = etSchema.FindProperty(nameof(InboxEntryEntity.LockedUntil))!;
        lockProp.GetColumnName().Should().Be("locked_until");
        lockProp.IsConcurrencyToken.Should().BeTrue();

        var procProp = etSchema.FindProperty(nameof(InboxEntryEntity.ProcessedAt))!;
        procProp.GetColumnName().Should().Be("processed_at");
        procProp.IsNullable.Should().BeFalse();

        etSchema.GetIndexes().Should().ContainSingle(i => i.GetDatabaseName() == "ix_custom_inbox_status_processed_at");
    }

    [Fact]
    public async Task DirectDbContext_ChangeTrackerGuardsTimeFallbackBoundariesPurgeAndScopes_HandledCorrectly()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();
        await using (var spInit = await BuildSqliteServiceProviderAsync(cs))
        {
            await Task.Yield();
        }

        var directOpts = new DbContextOptionsBuilder<TestInboxDbContext>().UseSqlite(cs).Options;
        await using var db = new TestInboxDbContext(directOpts);
        var storeNoTime = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(db, timeProvider: null);

        var t0 = new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero);

        // Argument validation across all methods
        await Assert.ThrowsAsync<ArgumentNullException>(() => storeNoTime.TryClaimAsync(null!, TimeSpan.FromMinutes(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.TryClaimAsync(new InboxEntry(" ", "c", t0), TimeSpan.FromMinutes(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.TryClaimAsync(new InboxEntry("m", " ", t0), TimeSpan.FromMinutes(1)).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.CompleteAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.CompleteAsync("m", " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.ReleaseAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.ReleaseAsync("m", " ").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.HasBeenProcessedAsync(" ", "c").AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => storeNoTime.HasBeenProcessedAsync("m", " ").AsTask());

        // TimeProvider=null uses entry.ProcessedAt as now; exact LockedUntil == now is expired
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-ct", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        db.ChangeTracker.Entries().Should().BeEmpty();

        (await storeNoTime.TryClaimAsync(new InboxEntry("m-ct", "c1", t0.AddMinutes(4)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyInProgress);
        db.ChangeTracker.Entries().Should().BeEmpty();

        // Exact LockedUntil == now boundary -> re-claimed!
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-ct", "c1", t0.AddMinutes(5)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        db.ChangeTracker.Entries().Should().BeEmpty();

        // ReleaseAsync returns true and clears ChangeTracker; second ReleaseAsync returns false
        (await storeNoTime.ReleaseAsync("m-ct", "c1")).Should().BeTrue();
        db.ChangeTracker.Entries().Should().BeEmpty();
        (await storeNoTime.ReleaseAsync("m-ct", "c1")).Should().BeFalse();

        // Stale tracked entities must be cleared BEFORE TryClaimAsync / CompleteAsync / ReleaseAsync / PurgeExpiredEntriesAsync
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-stale", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        db.Attach(new InboxEntryEntity { MessageId = "m-stale", ConsumerName = "c1", Status = InboxEntryStatus.Completed, ProcessedAt = t0 });
        (await storeNoTime.CompleteAsync("m-stale", "c1")).Should().BeTrue();
        db.ChangeTracker.Entries().Should().BeEmpty();

        // Stale tracked Completed entity when DB is actually expired InProgress must be cleared BEFORE TryClaimAsync
        var dbExpired = new TestInboxDbContext(directOpts);
        var fakeClock = new FakeTimeProvider(t0);
        var storeWithClock = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(dbExpired, fakeClock);
        (await storeWithClock.TryClaimAsync(new InboxEntry("m-clock", "c1", t0.AddHours(-1)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        // ProcessedAt was 1h ago, but TimeProvider gave LockedUntil = t0 + 5m, so at t0 + 2m it is STILL in progress!
        fakeClock.Advance(TimeSpan.FromMinutes(2));
        (await storeWithClock.TryClaimAsync(new InboxEntry("m-clock", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyInProgress);

        // Advance past expiration; pre-attach stale Completed entity in dbExpired
        fakeClock.Advance(TimeSpan.FromMinutes(4));
        dbExpired.Attach(new InboxEntryEntity { MessageId = "m-clock", ConsumerName = "c1", Status = InboxEntryStatus.Completed, ProcessedAt = t0 });
        (await storeWithClock.TryClaimAsync(new InboxEntry("m-clock", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        dbExpired.ChangeTracker.Entries().Should().BeEmpty();

        // Stale tracked entity showing InProgress when DB is Completed must not misreport TryClaimAsync
        db.Attach(new InboxEntryEntity { MessageId = "m-stale", ConsumerName = "c1", Status = InboxEntryStatus.InProgress, ProcessedAt = t0 });
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-stale", "c1", t0.AddHours(1)), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyCompleted);
        db.ChangeTracker.Entries().Should().BeEmpty();

        // Stale tracked Completed entity must not block ReleaseAsync on an actually InProgress row
        (await storeNoTime.TryClaimAsync(new InboxEntry("m-rel-stale", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        db.Attach(new InboxEntryEntity { MessageId = "m-rel-stale", ConsumerName = "c1", Status = InboxEntryStatus.Completed, ProcessedAt = t0 });
        (await storeNoTime.ReleaseAsync("m-rel-stale", "c1")).Should().BeTrue();
        db.ChangeTracker.Entries().Should().BeEmpty();

        // PurgeExpiredEntriesAsync exact boundary: ProcessedAt == cutoff must NOT be purged; Purge when dirty tracked entity exists clears ChangeTracker
        await storeNoTime.TryClaimAsync(new InboxEntry("m-eq-cutoff", "c1", t0), TimeSpan.FromMinutes(5));
        await storeNoTime.CompleteAsync("m-eq-cutoff", "c1");
        db.Attach(new InboxEntryEntity { MessageId = "m-eq-cutoff", ConsumerName = "c1", Status = InboxEntryStatus.Completed, ProcessedAt = t0.AddMinutes(-10) });
        (await storeNoTime.PurgeExpiredEntriesAsync(t0)).Should().Be(0);

        await storeNoTime.TryClaimAsync(new InboxEntry("m-old", "c1", t0.AddMinutes(-1)), TimeSpan.FromMinutes(5));
        await storeNoTime.CompleteAsync("m-old", "c1");
        (await storeNoTime.PurgeExpiredEntriesAsync(t0)).Should().Be(1);
        db.ChangeTracker.Entries().Should().BeEmpty();
        (await storeNoTime.HasBeenProcessedAsync("m-eq-cutoff", "c1")).Should().BeTrue();
    }

    [Fact]
    public async Task ScopedDisposal_TransactionEnlistmentAndConcurrencyConflicts_HandledCorrectly()
    {
        var cs = CreateSharedMemoryConnectionString();
        await using var keepAlive = new SqliteConnection(cs);
        await keepAlive.OpenAsync();

        var disposedCount = 0;
        var sc = new ServiceCollection();
        sc.AddLogging();
        sc.AddScoped(_ => new DisposalTracker(() => Interlocked.Increment(ref disposedCount)));
        sc.AddDbContext<TrackedInboxDbContext>(o => o.UseSqlite(cs));
        sc.AddEntityFrameworkCoreInbox<TrackedInboxDbContext>();
        await using (var sp = sc.BuildServiceProvider())
        {
            await using (var initScope = sp.CreateAsyncScope())
            {
                await initScope.ServiceProvider.GetRequiredService<TrackedInboxDbContext>().Database.EnsureCreatedAsync();
            }

            disposedCount = 0;
            var scopedStore = sp.GetRequiredService<IInboxStore>();
            var t0 = DateTimeOffset.UtcNow;
            (await scopedStore.TryClaimAsync(new InboxEntry("sc-1", "c1", t0), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
            (await scopedStore.ReleaseAsync("sc-1", "c1")).Should().BeTrue();
            (await scopedStore.HasBeenProcessedAsync("sc-1", "c1")).Should().BeFalse();
            disposedCount.Should().Be(3);
        }

        // Scoped non-relational DbContext fails enlistment AND still disposes the created scope
        var nonRelDisposed = 0;
        var scNonRel = new ServiceCollection();
        scNonRel.AddScoped(_ => new DisposalTracker(() => Interlocked.Increment(ref nonRelDisposed)));
        scNonRel.AddDbContext<TrackedInboxDbContext>(o => o.UseInMemoryDatabase(Guid.NewGuid().ToString("N")));
        scNonRel.AddEntityFrameworkCoreInbox<TrackedInboxDbContext>();
        await using (var spNonRel = scNonRel.BuildServiceProvider())
        {
            var nrStore = spNonRel.GetRequiredService<IInboxStore>();
            await using var rawConn = new SqliteConnection(cs);
            await rawConn.OpenAsync();
            await using var rawTx = await rawConn.BeginTransactionAsync();
            Func<Task> act = async () => await nrStore.CompleteAsync("m", "c", rawTx.ToInboxContext());
            (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("non-relational");
            nonRelDisposed.Should().Be(1);
        }

        // Direct DbContext transaction edge cases
        var directOpts = new DbContextOptionsBuilder<TestInboxDbContext>().UseSqlite(cs).Options;
        await using var directDb = new TestInboxDbContext(directOpts);
        var directStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(directDb);

        // 1. Committed/disposed EF CurrentTransaction cleared cleanly before transactionless call
        await using (var efTx = await directDb.Database.BeginTransactionAsync())
        {
            await efTx.CommitAsync();
        }
        (await directStore.HasBeenProcessedAsync("none", "c1")).Should().BeFalse();

        // 2. IInboxTransactionContext holding TDbContext as Connection with valid tx vs null tx
        await using (var dbTx = await directDb.Database.BeginTransactionAsync())
        {
            var ctxTx = Substitute.For<IInboxTransactionContext>();
            ctxTx.Connection.Returns(directDb);
            ctxTx.Transaction.Returns(dbTx);
            (await directStore.TryClaimAsync(new InboxEntry("dbctx-tx", "c1", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5), ctxTx)).Should().Be(InboxClaimResult.Claimed);

            var nullTxCtx = Substitute.For<IInboxTransactionContext>();
            nullTxCtx.Connection.Returns(directDb);
            nullTxCtx.Transaction.Returns((object?)null);
            Func<Task> noTx = async () => await directStore.CompleteAsync("dbctx-tx", "c1", nullTxCtx);
            (await noTx.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("no active transaction");
            await dbTx.CommitAsync();
        }

        // 3. Partial null rawConn/rawTx and disposed rawTx validation
        await using (var conn = new SqliteConnection(cs))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            var onlyConn = Substitute.For<IInboxTransactionContext>();
            onlyConn.Connection.Returns(conn);
            onlyConn.Transaction.Returns((object?)null);
            (await Assert.ThrowsAsync<InvalidOperationException>(() => directStore.CompleteAsync("x", "c", onlyConn).AsTask()))
                .Message.Should().Contain("EntityFrameworkCoreInboxStore<TestInboxDbContext>");

            var onlyTx = Substitute.For<IInboxTransactionContext>();
            onlyTx.Connection.Returns((object?)null);
            onlyTx.Transaction.Returns(tx);
            (await Assert.ThrowsAsync<InvalidOperationException>(() => directStore.CompleteAsync("x", "c", onlyTx).AsTask()))
                .Message.Should().Contain("EntityFrameworkCoreInboxStore<TestInboxDbContext>");

            var completedTx = tx.ToInboxContext();
            await tx.CommitAsync();
            var deadEx = await Assert.ThrowsAsync<InvalidOperationException>(() => directStore.CompleteAsync("x", "c", completedTx).AsTask());
            deadEx.Message.Should().Contain("already completed or been disposed");
        }

        // 4. Stale committed EF CurrentTransaction (same connection) replaced cleanly with new tx2 + SaveChanges interceptor verifies Purge returns early on 0
        await using (var connReuse = new SqliteConnection(cs))
        {
            await connReuse.OpenAsync();
            var reuseOpts = new DbContextOptionsBuilder<TestInboxDbContext>().UseSqlite(connReuse).Options;
            await using var reuseDb = new TestInboxDbContext(reuseOpts);
            var reuseStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(reuseDb);
            await using var txOld = await connReuse.BeginTransactionAsync();
            await reuseDb.Database.UseTransactionAsync(txOld);
            await txOld.CommitAsync(); // CurrentTransaction != null, txOld.Connection == null, connReuse still Open
            await using var txNew = await connReuse.BeginTransactionAsync();
            (await reuseStore.TryClaimAsync(new InboxEntry("reuse-tx-1", "c1", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5), txNew.ToInboxContext())).Should().Be(InboxClaimResult.Claimed);
            await txNew.CommitAsync();
        }

        var saveCount = 0;
        var countingOpts = new DbContextOptionsBuilder<TestInboxDbContext>()
            .UseSqlite(cs)
            .AddInterceptors(new CountingSaveInterceptor(() => Interlocked.Increment(ref saveCount)))
            .Options;
        await using (var countDb = new TestInboxDbContext(countingOpts))
        {
            var countStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(countDb);
            (await countStore.PurgeExpiredEntriesAsync(new DateTimeOffset(1999, 1, 1, 0, 0, 0, TimeSpan.Zero))).Should().Be(0);
            saveCount.Should().Be(0);
        }

        // 5. SaveChangesInterceptor concurrency & DbUpdateException conflict paths
        var raceMode = "";
        var raceInterceptor = new RaceConditionSaveInterceptor(cs, () => raceMode);
        var raceOpts = new DbContextOptionsBuilder<TestInboxDbContext>().UseSqlite(cs).AddInterceptors(raceInterceptor).Options;
        await using var raceDb = new TestInboxDbContext(raceOpts);
        var raceStore = new EntityFrameworkCoreInboxStore<TestInboxDbContext>(raceDb);

        raceMode = "insert-inprogress";
        (await raceStore.TryClaimAsync(new InboxEntry("race-1", "c1", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyInProgress);
        raceDb.ChangeTracker.Entries().Should().BeEmpty();

        raceMode = "insert-completed";
        (await raceStore.TryClaimAsync(new InboxEntry("race-2", "c1", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyCompleted);
        raceDb.ChangeTracker.Entries().Should().BeEmpty();

        raceMode = "";
        var past = DateTimeOffset.UtcNow.AddHours(-2);
        (await raceStore.TryClaimAsync(new InboxEntry("race-3", "c1", past), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        raceMode = "complete-underneath";
        (await raceStore.TryClaimAsync(new InboxEntry("race-3", "c1", DateTimeOffset.UtcNow), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.AlreadyCompleted);
        raceDb.ChangeTracker.Entries().Should().BeEmpty();

        (await raceStore.TryClaimAsync(new InboxEntry("race-4", "c1", past), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        raceMode = "complete-underneath";
        (await raceStore.CompleteAsync("race-4", "c1")).Should().BeFalse();
        raceDb.ChangeTracker.Entries().Should().BeEmpty();

        (await raceStore.TryClaimAsync(new InboxEntry("race-5", "c1", past), TimeSpan.FromMinutes(5))).Should().Be(InboxClaimResult.Claimed);
        raceMode = "delete-underneath";
        (await raceStore.ReleaseAsync("race-5", "c1")).Should().BeFalse();
        raceDb.ChangeTracker.Entries().Should().BeEmpty();
    }

    private sealed class DisposalTracker(Action onDispose) : IDisposable
    {
        public void Dispose() => onDispose();
    }

    private sealed class TrackedInboxDbContext(DbContextOptions<TrackedInboxDbContext> options, DisposalTracker tracker) : DbContext(options)
    {
        private readonly DisposalTracker _tracker = tracker;
        protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.MapInboxEntries();
    }

    private sealed class CountingSaveInterceptor(Action onSaving) : SaveChangesInterceptor
    {
        public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            onSaving();
            return base.SavingChangesAsync(eventData, result, cancellationToken);
        }
    }

    private sealed class RaceConditionSaveInterceptor(string connectionString, Func<string> getMode) : SaveChangesInterceptor
    {
        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            var mode = getMode();
            if (string.IsNullOrEmpty(mode) || eventData.Context is null)
            {
                return await base.SavingChangesAsync(eventData, result, cancellationToken);
            }

            await using var conn = new SqliteConnection(connectionString);
            await conn.OpenAsync(cancellationToken);
            await using var cmd = conn.CreateCommand();
            var nowText = DateTimeOffset.UtcNow.ToString("O");
            var futureText = DateTimeOffset.UtcNow.AddMinutes(10).ToString("O");
            if (mode == "insert-inprogress")
            {
                cmd.CommandText = $"INSERT INTO inbox_messages (message_id, consumer_name, status, locked_until, processed_at) VALUES ('race-1', 'c1', 0, '{futureText}', '{nowText}');";
            }
            else if (mode == "insert-completed")
            {
                cmd.CommandText = $"INSERT INTO inbox_messages (message_id, consumer_name, status, locked_until, processed_at) VALUES ('race-2', 'c1', 1, NULL, '{nowText}');";
            }
            else if (mode == "complete-underneath")
            {
                var entry = eventData.Context.ChangeTracker.Entries<InboxEntryEntity>().First();
                cmd.CommandText = $"UPDATE inbox_messages SET status = 1, locked_until = NULL WHERE message_id = '{entry.Entity.MessageId}' AND consumer_name = 'c1';";
            }
            else if (mode == "delete-underneath")
            {
                var entry = eventData.Context.ChangeTracker.Entries<InboxEntryEntity>().First();
                cmd.CommandText = $"DELETE FROM inbox_messages WHERE message_id = '{entry.Entity.MessageId}' AND consumer_name = 'c1';";
            }

            if (!string.IsNullOrEmpty(cmd.CommandText))
            {
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }

            return await base.SavingChangesAsync(eventData, result, cancellationToken);
        }
    }
}
