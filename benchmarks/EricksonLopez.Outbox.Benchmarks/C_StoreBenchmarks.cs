// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Testing;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Wolverine;

namespace EricksonLopez.Outbox.Benchmarks;

[MemoryDiagnoser]
[SimpleJob(iterationCount: 15, warmupCount: 10)]
[HideColumns("Error", "StdDev", "Median", "RatioSD")]
public class C_StoreBenchmarks
{
    private InMemoryOutboxStore _store = null!;
    private OrderCreatedEvent _event = null!;
    private IServiceProvider _serviceProvider = null!;
    private IServiceScope _scope = null!;
    private Microsoft.Extensions.Hosting.IHost _host = null!;
    private IPublishEndpoint _massTransitPublishEndpoint = null!;
    private IMessageBus _wolverineBus = null!;

    [GlobalSetup]
    public void Setup()
    {
        _store = new InMemoryOutboxStore();
        _event = new OrderCreatedEvent(Guid.NewGuid(), 99.99m, DateTimeOffset.UtcNow);

        var hostBuilder = Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .ConfigureServices((context, services) =>
            {
                // MassTransit
                services.AddMassTransit(x =>
                {
                    x.UsingInMemory((busContext, cfg) =>
                    {
                        cfg.ConfigureEndpoints(busContext);
                    });
                });

                // Wolverine
                services.AddWolverine(opts => { });
            });

        _host = hostBuilder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        _serviceProvider = _host.Services;
        _scope = _serviceProvider.CreateScope();
        _massTransitPublishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
        _wolverineBus = _scope.ServiceProvider.GetRequiredService<IMessageBus>();
    }

    [GlobalCleanup]
    public async Task Cleanup()
    {
        _scope?.Dispose();
        if (_host != null)
        {
            await _host.StopAsync();
            _host.Dispose();
        }
    }

    [IterationCleanup]
    public void IterationCleanup()
    {
        _store?.Reset();
    }

    [Benchmark(Baseline = true)]
    public async ValueTask MassTransit_InMemory_Publish()
    {
        await _massTransitPublishEndpoint.Publish(_event);
    }

    [Benchmark]
    public async ValueTask Wolverine_InMemory_Publish()
    {
        await _wolverineBus.PublishAsync(_event);
    }

    [Benchmark]
    public async ValueTask EricksonLopezOutbox_StoreAsync_Single()
    {
        await _store.StoreAsync(_event, null!);
    }

    [Benchmark]
    public async ValueTask EricksonLopezOutbox_StoreAsync_Fluent()
    {
        await _store
            .Publish(_event)
            .WithTransaction(null!)
            .WithHeader("TenantId", "t-benchmark")
            .StoreAsync();
    }
}
