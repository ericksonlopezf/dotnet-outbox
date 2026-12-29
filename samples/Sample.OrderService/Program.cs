// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using EricksonLopez.Inbox;
using EricksonLopez.Inbox.PostgreSql;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Generated;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Pipeline;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Sample.OrderService;
using Sample.OrderService.Endpoints;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Infrastructure.Customization;
using Sample.OrderService.Infrastructure.Interceptors;
using Sample.OrderService.Levels;

ILevel[] levels =
[
    new Level00_ConceptualFoundation(),
    new Level01_QuickStart(),
    new Level02_Configuration(),
    new Level03_RealWorldDomainScenarios(),
    new Level04_DomainEventsAndTooling(),
    new Level05_ProcessingAndConcurrency(),
    new Level06_ErrorHandlingAndRecovery(),
    new Level07_ZeroAllocationAndScalability(),
    new Level08_ExtensibilityAndPipeline(),
    new Level09_SatelliteAdaptersAndEcosystem(),
    new Level10_EnterpriseDualFamilyInbox(),
    new Level11_AdministrationAndDlq(),
    new Level12_TestingAndVerification(),
    new Level13_DiagnosticsAndOpenTelemetry()
];

if (args.Contains("--all", StringComparer.OrdinalIgnoreCase) ||
    args.Contains("-a", StringComparer.OrdinalIgnoreCase) ||
    args.Contains("--showcase", StringComparer.OrdinalIgnoreCase))
{
    return await RunAllLevelsAsync(levels);
}

var levelArgIndex = Array.FindIndex(args, static a => a.Equals("--level", StringComparison.OrdinalIgnoreCase));
if (levelArgIndex >= 0 && levelArgIndex + 1 < args.Length &&
    int.TryParse(args[levelArgIndex + 1], NumberStyles.Integer, CultureInfo.InvariantCulture, out int requestedLevel))
{
    var match = levels.FirstOrDefault(l => l.LevelNumber == requestedLevel);
    if (match is null)
    {
        Console.Error.WriteLine($"[ERROR] Level {requestedLevel} was not found.");
        return 1;
    }

    return await RunSingleLevelAsync(match);
}

if (args.Contains("--serve", StringComparer.OrdinalIgnoreCase))
{
    await RunWebHostAsync(args);
    return 0;
}

if (Console.IsInputRedirected)
{
    return await RunAllLevelsAsync(levels);
}

return await RunInteractiveMenuAsync(levels, args);

static async Task<int> RunAllLevelsAsync(ILevel[] allLevels)
{
    var totalSw = Stopwatch.StartNew();
    Console.WriteLine("================================================================================");
    Console.WriteLine("  EricksonLopez.Outbox + EricksonLopez.Inbox Showcase (Levels 00..13)");
    Console.WriteLine("================================================================================");

    foreach (var level in allLevels.OrderBy(static l => l.LevelNumber))
    {
        int code = await RunSingleLevelAsync(level);
        if (code != 0)
        {
            return code;
        }
    }

    totalSw.Stop();
    Console.WriteLine("================================================================================");
    Console.WriteLine($"  [PASS] All {allLevels.Length} levels completed cleanly in {totalSw.ElapsedMilliseconds} ms.");
    Console.WriteLine("================================================================================");
    return 0;
}

static async Task<int> RunSingleLevelAsync(ILevel level)
{
    var sw = Stopwatch.StartNew();
    Console.WriteLine($"\n--- Level {level.LevelNumber:00}: {level.Title} ---");
    try
    {
        await level.RunAsync();
        sw.Stop();
        Console.WriteLine($"--- [OK] Level {level.LevelNumber:00} finished in {sw.ElapsedMilliseconds} ms ---");
        return 0;
    }
    catch (Exception ex)
    {
        sw.Stop();
        Console.Error.WriteLine($"--- [FAIL] Level {level.LevelNumber:00} failed after {sw.ElapsedMilliseconds} ms: {ex} ---");
        return 1;
    }
}

static async Task<int> RunInteractiveMenuAsync(ILevel[] allLevels, string[] webArgs)
{
    while (true)
    {
        if (!Console.IsOutputRedirected)
        {
            Console.Clear();
        }

        Console.WriteLine("================================================================================");
        Console.WriteLine("  EricksonLopez.Outbox & EricksonLopez.Inbox Interactive Showcase");
        Console.WriteLine("================================================================================");
        foreach (var level in allLevels.OrderBy(static l => l.LevelNumber))
        {
            Console.WriteLine($"  [{level.LevelNumber:00}] {level.Title}");
        }

        Console.WriteLine("  [A]  Run all levels autonomously (--all)");
        Console.WriteLine("  [W]  Start Minimal API & Swagger host (--serve)");
        Console.WriteLine("  [Q]  Quit");
        Console.Write("\nSelect option: ");

        var input = Console.ReadLine()?.Trim();
        if (string.IsNullOrEmpty(input) || input.Equals("Q", StringComparison.OrdinalIgnoreCase))
        {
            return 0;
        }

        if (input.Equals("A", StringComparison.OrdinalIgnoreCase))
        {
            int code = await RunAllLevelsAsync(allLevels);
            if (code != 0)
            {
                return code;
            }
        }
        else if (input.Equals("W", StringComparison.OrdinalIgnoreCase))
        {
            await RunWebHostAsync(webArgs);
            return 0;
        }
        else if (int.TryParse(input, NumberStyles.Integer, CultureInfo.InvariantCulture, out int num))
        {
            var match = allLevels.FirstOrDefault(l => l.LevelNumber == num);
            if (match is not null)
            {
                await RunSingleLevelAsync(match);
            }
            else
            {
                Console.WriteLine($"Unknown level: {num}");
            }
        }

        Console.Write("\nPress ENTER to continue...");
        _ = Console.ReadLine();
    }
}

static async Task RunWebHostAsync(string[] webArgs)
{
    var builder = WebApplication.CreateBuilder(webArgs);

    builder.Services.AddEndpointsApiExplorer();
    builder.Services.AddSwaggerGen(c =>
    {
        c.SwaggerDoc("v1", new()
        {
            Title = "EricksonLopez.Outbox & Inbox Showcase",
            Version = "v1",
            Description = "Reference Minimal API host demonstrating Outbox + Two-Phase Inbox patterns."
        });
    });

    builder.Services.AddOpenTelemetry()
        .ConfigureResource(resource => resource.AddService("Sample.OrderService"))
        .WithTracing(tracing => tracing
            .AddSource("EricksonLopez.Outbox")
            .AddAspNetCoreInstrumentation()
            .AddHttpClientInstrumentation()
            .AddNpgsql()
            .AddOtlpExporter())
        .WithMetrics(metrics => metrics
            .AddMeter("EricksonLopez.Outbox")
            .AddAspNetCoreInstrumentation()
            .AddHttpClientInstrumentation()
            .AddOtlpExporter());

    var connectionString = builder.Configuration.GetConnectionString("Postgres")
        ?? Environment.GetEnvironmentVariable("POSTGRES_CONNECTION")
        ?? "Host=localhost;Database=outbox_showcase;Username=postgres";

    builder.Services.AddHealthChecks()
        .AddNpgSql(connectionString)
        .AddOutbox(warningThreshold: 500);

    builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(connectionString));
    builder.Services.AddMediatR(cfg => cfg.RegisterServicesFromAssembly(typeof(AppDbContext).Assembly));
    builder.Services.AddScoped<PublishDomainEventsInterceptor>();

    builder.Services.AddDbContext<AppDbContext>((sp, options) =>
    {
        var dataSource = sp.GetRequiredService<NpgsqlDataSource>();
        var interceptor = sp.GetRequiredService<PublishDomainEventsInterceptor>();
        options.UseNpgsql(dataSource).AddInterceptors(interceptor);
    });

    builder.Services.AddSingleton<IOutboxRepository, PostgreSqlOutboxRepository>();
    builder.Services.AddSingleton<IDeadLetterRepository, PostgreSqlDeadLetterRepository>();
    builder.Services.AddSingleton<IBrokerPublisher, ConsoleBrokerPublisher>();
    builder.Services.AddSingleton<IOutboxMiddleware, TelemetryOutboxMiddleware>();
    builder.Services.AddSingleton<IOutboxMiddleware, MessageFilterMiddleware>();
    builder.Services.AddSingleton<IOutboxMiddleware, HeaderEnrichmentMiddleware>();
    builder.Services.AddSingleton<EricksonLopez.Outbox.Diagnostics.IErrorSanitizer, CustomErrorSanitizer>();
    builder.Services.AddScoped<ManualOutboxDispatcher>();

    builder.Services.AddOutbox(options =>
    {
        options.UseGeneratedTypes();
        options.UseSerializer(new EricksonLopez.Outbox.Serialization.NativeAotJsonSerializer(OutboxJsonContext.Default));
    });

    builder.Services.AddOutboxDispatcher(options =>
    {
        options.BatchSize = 100;
        options.PollingInterval = TimeSpan.FromMilliseconds(500);
        options.UseAdaptivePolling = true;
        options.MaxDegreeOfParallelism = Math.Min(Environment.ProcessorCount, 8);
        options.ChannelCapacity = 1000;
        options.MaxRetryCount = 10;
        options.ReclaimTimeout = TimeSpan.FromMinutes(5);
        options.ReclaimInterval = TimeSpan.FromMinutes(1);
        options.DbRetryMaxAttempts = 3;
        options.DbRetryBaseDelayMs = 50;
        options.HasOnlySingletonMiddlewares = true;
    });

    builder.Services.AddInbox(options =>
    {
        options.RetentionPeriod = TimeSpan.FromDays(7);
        options.ClaimLeaseDuration = TimeSpan.FromMinutes(5);
        options.CleanupInterval = TimeSpan.FromHours(1);
    });
    builder.Services.AddPostgreSqlInbox(options =>
    {
        options.SchemaName = "inbox";
        options.TableName = "inbox_messages";
    });

    var app = builder.Build();

    app.UseSwagger();
    app.UseSwaggerUI(c => c.SwaggerEndpoint("/swagger/v1/swagger.json", "Outbox Showcase v1"));

    app.MapHealthChecks("/health", new HealthCheckOptions
    {
        ResponseWriter = async (context, report) =>
        {
            context.Response.ContentType = "application/json";
            var result = System.Text.Json.JsonSerializer.Serialize(new
            {
                status = report.Status.ToString(),
                checks = report.Entries.Select(e => new { name = e.Key, status = e.Value.Status.ToString(), description = e.Value.Description })
            });
            await context.Response.WriteAsync(result);
        }
    });

    app.MapLevel0Conceptual();
    app.MapLevel1QuickStart();
    app.MapLevel2Configuration();
    app.MapLevel3RealUseCases();
    app.MapLevel4AdvancedIntegration();
    app.MapLevel5Processing();
    app.MapLevel6ErrorHandling();
    app.MapLevel7Scalability();
    app.MapLevel8Customization();
    app.MapLevel9Extensions();
    app.MapLevel10InboxIdempotency();
    app.MapLevel11Administration();

    await app.RunAsync();
}
