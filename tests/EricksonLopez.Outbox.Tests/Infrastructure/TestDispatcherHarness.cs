// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;

namespace EricksonLopez.Outbox.Tests.Infrastructure;

internal sealed class TestDispatcherHarness : IDisposable
{
    public ServiceCollection Services { get; } = new();

    public ServiceProvider? Provider { get; private set; }

    public IBrokerPublisher Publisher { get; set; } = Substitute.For<IBrokerPublisher>();

    public IOutboxRepository Repository { get; set; } = Substitute.For<IOutboxRepository>();

    public IDeadLetterRepository DeadLetterRepository { get; set; } = Substitute.For<IDeadLetterRepository>();

    public IErrorSanitizer ErrorSanitizer { get; set; } = Substitute.For<IErrorSanitizer>();

    public OutboxMetrics Metrics { get; } = new();

    public OutboxDispatcherOptions DispatcherOptions { get; } = new()
    {
        UseAdaptivePolling = false,
        PollingInterval = TimeSpan.FromMilliseconds(10),
        BatchSize = 10
    };

    public OutboxRuntimeOptions RuntimeOptions { get; } = new();

    public ServiceProvider BuildProvider()
    {
        Services.AddScoped(_ => Repository);
        Services.AddScoped(_ => DeadLetterRepository);
        Provider = Services.BuildServiceProvider();
        return Provider;
    }

    public OutboxChannel CreateChannel()
    {
        if (Provider == null) BuildProvider();
        return new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            Publisher,
            Options.Create(DispatcherOptions),
            Options.Create(RuntimeOptions),
            Metrics,
            Provider!.GetRequiredService<IServiceScopeFactory>(),
            ErrorSanitizer,
            TimeProvider.System);
    }

    public AdaptivePoller CreatePoller(OutboxChannel channel, TimeProvider? timeProvider = null)
    {
        if (Provider == null) BuildProvider();
        return new AdaptivePoller(
            Provider!,
            channel,
            Options.Create(DispatcherOptions),
            NullLogger<AdaptivePoller>.Instance,
            Metrics,
            timeProvider ?? TimeProvider.System);
    }

    public void Dispose()
    {
        Provider?.Dispose();
    }
}
