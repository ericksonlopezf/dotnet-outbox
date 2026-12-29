// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.EntityFrameworkCore;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Storage.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Sample.OrderService.Domain.Aggregates.OrderAggregate;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Infrastructure.Interceptors;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level04_DomainEventsAndTooling : ILevel
{
    public int LevelNumber => 4;
    public string Title => "Domain Events, EF Core Interceptor & Compile-Time Roslyn Tooling";

    public async Task RunAsync()
    {
        // 1. Inspect source-generated compile-time registry
        var aliases = OutboxRegistrationExtensions.GetRegisteredAliases();
        var types = OutboxRegistrationExtensions.GetRegisteredTypes();
        OutboxRegistrationExtensions.ValidateJsonSerializerContext(OutboxJsonContext.Default);

        if (!aliases.Contains("order.created.v1") || types.Count < 3)
        {
            throw new InvalidOperationException("Source-generated type mapping did not discover expected [OutboxMessage] types.");
        }

        // 2. Run EF Core SQLite in-memory with PublishDomainEventsInterceptor
        await using var keeper = new Microsoft.Data.Sqlite.SqliteConnection("Data Source=:memory:");
        await keeper.OpenAsync();

        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));
        services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();
        services.AddScoped<PublishDomainEventsInterceptor>();
        services.AddDbContext<AppDbContext>((sp, opt) =>
        {
            var interceptor = sp.GetRequiredService<PublishDomainEventsInterceptor>();
            opt.UseSqlite(keeper).AddInterceptors(interceptor);
        });
        services.AddOutbox(options =>
        {
            options.UseGeneratedTypes(OutboxJsonContext.Default);
        });
        services.AddOutboxEntityFrameworkCore<AppDbContext>();

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        await db.Database.EnsureCreatedAsync();

        var order = Order.Create("CUST-EF-L4", 425.50m);
        db.Orders.Add(order);
        await db.SaveChangesAsync(CancellationToken.None);

        var efRepo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
        var pending = await efRepo.FetchPendingAsync(10, CancellationToken.None);
        if (pending.Count != 1)
        {
            throw new InvalidOperationException($"Expected 1 EF Core intercepted outbox message, found {pending.Count}.");
        }

        await efRepo.MarkAsDispatchedAsync(pending, CancellationToken.None);
        Console.WriteLine($"[Level 04] Verified {aliases.Count} source-generated aliases and EF Core domain-event interception.");
    }
}
