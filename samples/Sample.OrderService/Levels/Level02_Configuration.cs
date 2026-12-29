// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Storage.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level02_Configuration : ILevel
{
    public int LevelNumber => 2;
    public string Title => "Complete Configuration, Fluent Builders & AOT JsonSerializerContext";

    public async Task RunAsync()
    {
        await using var harness = await SqliteRuntimeHarness.CreateAsync();

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();

        services.AddOutbox(options =>
        {
            options.UseGeneratedTypes(OutboxJsonContext.Default);
            options.UseSqlite(_ => harness.CreateConnection());
            options.ConfigureRuntimeOptions(rt =>
            {
                rt.InstanceId = "showcase-node-01";
                rt.SchemaName = "outbox";
                rt.TableName = "messages";
                rt.MaxPayloadSizeInBytes = 512 * 1024;
                rt.MaxHeaderSizeInBytes = 32 * 1024;
                rt.ThrowOnUnregisteredType = true;
                rt.MaxMessageAge = TimeSpan.FromDays(14);
                rt.MaxBackoffSeconds = 1800;
                rt.LargeTableThreshold = 25_000;
                rt.DeleteOnDispatch = false; // Retain dispatched rows for cleanup demonstration
                rt.MaxStoreRatePerSecond = 0;
                rt.MaxRetryCount = 5;
                rt.ReclaimBatchLimit = 100;
                rt.IncludeMessageTypeTag = true;
            });
        });

        services.AddOutboxDispatcher(d =>
        {
            d.BatchSize = 50;
            d.MaxDegreeOfParallelism = 2;
            d.PollingInterval = TimeSpan.FromMilliseconds(250);
            d.UseAdaptivePolling = true;
            d.ChannelCapacity = 500;
            d.MaxBatchesPerSecond = 0;
            d.MaxRetryCount = 5;
            d.ReclaimTimeout = TimeSpan.FromMinutes(5);
            d.ReclaimInterval = TimeSpan.FromMinutes(1);
            d.DbRetryMaxAttempts = 3;
            d.DbRetryBaseDelayMs = 25;
            d.PendingCountRefreshInterval = TimeSpan.FromSeconds(15);
            d.EnableAutoLeaseRenewal = true;
            d.LeaseRenewalInterval = TimeSpan.FromSeconds(90);
            d.HasOnlySingletonMiddlewares = true;
        });

        services.AddOutboxCleanupService(c =>
        {
            c.Enabled = true;
            c.RetentionPeriod = TimeSpan.FromDays(7);
            c.CleanupInterval = TimeSpan.FromHours(1);
            c.BatchSize = 500;
        });

        services.AddHealthChecks()
            .AddOutbox(name: "outbox-showcase", warningThreshold: 500, tags: "ready");

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutbox>();

        // Validate AOT JsonSerializerContext explicitly
        OutboxRegistrationExtensions.ValidateJsonSerializerContext(OutboxJsonContext.Default);

        // Exercise all OutboxMessageBuilder<T> fluent methods (except WithAmbientTransaction, shown in Level 05)
        await using (var conn = await harness.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            var evt = new OrderCreatedEvent(Guid.NewGuid(), "CUST-CFG", 299.00m, DateTimeOffset.UtcNow);
            await outbox.Publish(evt)
                .WithTransaction(tx.ToOutboxContext())
                .WithCorrelationId("corr-cfg-001")
                .WithCausationId("cause-cfg-001")
                .WithTenantId("tenant-alpha")
                .WithCompanyId("company-01")
                .WithHeader("x-region", "us-east-1")
                .WithDelay(TimeSpan.FromMilliseconds(10))
                .StoreAsync(CancellationToken.None);

            var scheduled = new OrderConfirmedEvent(Guid.NewGuid(), DateTimeOffset.UtcNow);
            await outbox.Publish(scheduled)
                .WithTransaction(tx.ToOutboxContext())
                .WithDeliverAt(DateTimeOffset.UtcNow.AddMinutes(10))
                .StoreAsync(CancellationToken.None);

            await tx.CommitAsync();
        }

        // Verify OutboxHealthCheck (Unhealthy while registered dispatcher is stopped, Healthy in producer-only container)
        var repo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
        var hc = new OutboxHealthCheck(provider, repo, Options.Create(new OutboxHealthCheckOptions { WarningThreshold = 100 }));
        var health = await hc.CheckHealthAsync(new HealthCheckContext());
        if (health.Status != HealthStatus.Unhealthy)
        {
            throw new InvalidOperationException($"Expected Unhealthy before dispatcher host starts, got {health.Status}.");
        }

        await using var producerOnly = new ServiceCollection().BuildServiceProvider();
        var producerHealth = await new OutboxHealthCheck(producerOnly, repo, Options.Create(new OutboxHealthCheckOptions())).CheckHealthAsync(new HealthCheckContext());
        if (producerHealth.Status != HealthStatus.Healthy)
        {
            throw new InvalidOperationException($"Expected Healthy in producer-only mode, got {producerHealth.Status}.");
        }

        var cleanup = new OutboxCleanupService(
            provider,
            Options.Create(new OutboxCleanupOptions { Enabled = true, RetentionPeriod = TimeSpan.FromDays(1), BatchSize = 100 }),
            scope.ServiceProvider.GetRequiredService<ILogger<OutboxCleanupService>>());
        int purged = await cleanup.PerformCleanupAsync();

        // Exercise InboxOptions defaults
        var inboxOpts = new InboxOptions
        {
            RetentionPeriod = TimeSpan.FromDays(7),
            CleanupInterval = TimeSpan.FromHours(1),
            EnableAutomaticCleanup = true,
            ClaimLeaseDuration = TimeSpan.FromMinutes(5)
        };

        Console.WriteLine($"[Level 02] Verified Options, OutboxMessageBuilder, HealthCheck={health.Status}, Cleanup={purged}, InboxLease={inboxOpts.ClaimLeaseDuration}.");
    }
}
