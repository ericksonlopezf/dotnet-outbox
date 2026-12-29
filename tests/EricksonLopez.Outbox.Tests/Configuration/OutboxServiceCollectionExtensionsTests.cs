// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Configuration;

public class OutboxServiceCollectionExtensionsTests
{
    [Fact]
    public void AddOutbox_Registers_All_Required_Descriptors_And_Validators()
    {
        var services = new ServiceCollection();
        services.AddOutbox();

        services.Any(s => s.ServiceType == typeof(IHostedService) && s.ImplementationType == typeof(OutboxStartupValidator)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IOutbox) && s.ImplementationType == typeof(DefaultOutbox)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IValidateOptions<OutboxDispatcherOptions>) && s.ImplementationType == typeof(OutboxDispatcherOptionsValidator)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IValidateOptions<OutboxRuntimeOptions>) && s.ImplementationType == typeof(OutboxRuntimeOptionsValidator)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(global::EricksonLopez.Outbox.Diagnostics.OutboxMetrics)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(global::EricksonLopez.Outbox.Diagnostics.IErrorSanitizer)).Should().BeTrue();

        var provider = services.BuildServiceProvider();
        var dispOpts = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>();
        dispOpts.Should().NotBeNull();
        var runOpts = provider.GetRequiredService<IOptions<OutboxRuntimeOptions>>();
        runOpts.Should().NotBeNull();
        provider.GetRequiredService<TimeProvider>().Should().BeSameAs(TimeProvider.System);
    }

    [Fact]
    public void AddOutbox_With_Publisher_And_Routes_Resolves_BrokerSelector()
    {
        var services = new ServiceCollection();
        var defaultPub = Substitute.For<IBrokerPublisher>();
        var routePub = Substitute.For<IBrokerPublisher>();

        services.AddOutbox(options =>
        {
            options.UseBroker(_ => defaultPub);
            options.Route("custom-route").ToPublisher(routePub);
        });

        var provider = services.BuildServiceProvider();

        var selector = provider.GetRequiredService<IBrokerSelector>();
        var msgUnknown = new OutboxMessage(Guid.NewGuid(), "unknown-route", default, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var msgCustom = new OutboxMessage(Guid.NewGuid(), "custom-route", default, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        selector.GetPublisher(msgUnknown).Should().BeSameAs(defaultPub);
        selector.GetPublisher(msgCustom).Should().BeSameAs(routePub);

        var pub = provider.GetRequiredService<IBrokerPublisher>();
        pub.Should().BeSameAs(defaultPub);
    }

    [Fact]
    public void AddOutbox_Without_DefaultPublisher_Resolves_BrokerSelector_With_Null_Default()
    {
        var services = new ServiceCollection();
        services.AddOutbox();

        var provider = services.BuildServiceProvider();

        var selector = provider.GetRequiredService<IBrokerSelector>();
        var msg = new OutboxMessage(Guid.NewGuid(), "any", default, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
        var act = () => selector.GetPublisher(msg);
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void AddOutboxDispatcher_WithNullAction_Registers_DefaultOptions_And_Services()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IBrokerPublisher>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Persistence.IOutboxRepository>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Serialization.IOutboxSerializer>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Serialization.IOutboxMessageTypeResolver>());

        services.AddOutboxDispatcher();

        services.Any(s => s.ServiceType == typeof(OutboxDispatcherBackgroundService) && s.ImplementationType == typeof(OutboxDispatcherBackgroundService)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IHostedService)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(OutboxChannel) && s.ImplementationType == typeof(OutboxChannel)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(AdaptivePoller) && s.ImplementationType == typeof(AdaptivePoller)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IValidateOptions<OutboxDispatcherOptions>) && s.ImplementationType == typeof(OutboxDispatcherOptionsValidator)).Should().BeTrue();

        var provider = services.BuildServiceProvider();
        provider.GetServices<IHostedService>().OfType<OutboxDispatcherBackgroundService>()
            .Should().ContainSingle()
            .Which.Should().BeSameAs(provider.GetRequiredService<OutboxDispatcherBackgroundService>());
        var options = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        options.BatchSize.Should().Be(100);

        var poller = provider.GetRequiredService<AdaptivePoller>();
        var wakeup = provider.GetRequiredService<IPollerWakeup>();
        wakeup.Should().BeSameAs(poller);
        provider.GetRequiredService<TimeProvider>().Should().BeSameAs(TimeProvider.System);
    }

    [Fact]
    public void AddOutboxDispatcher_WithAction_ConfiguresOptions_And_Registers_Services()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IBrokerPublisher>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Persistence.IOutboxRepository>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Serialization.IOutboxSerializer>());
        services.AddSingleton(Substitute.For<global::EricksonLopez.Outbox.Serialization.IOutboxMessageTypeResolver>());

        services.AddOutboxDispatcher(options =>
        {
            options.BatchSize = 42;
            options.MaxDegreeOfParallelism = 4;
        });

        services.Any(s => s.ServiceType == typeof(OutboxDispatcherBackgroundService) && s.ImplementationType == typeof(OutboxDispatcherBackgroundService)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IHostedService)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(OutboxChannel)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(AdaptivePoller)).Should().BeTrue();
        services.Any(s => s.ServiceType == typeof(IValidateOptions<OutboxDispatcherOptions>) && s.ImplementationType == typeof(OutboxDispatcherOptionsValidator)).Should().BeTrue();

        var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        options.BatchSize.Should().Be(42);
        options.MaxDegreeOfParallelism.Should().Be(4);
    }

    [Fact]
    public void AddOutboxDispatcher_StandaloneWithoutLogging_ResolvesOptions()
    {
        var services = new ServiceCollection();
        services.AddOutboxDispatcher();

        var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        options.Should().NotBeNull();
        options.BatchSize.Should().Be(100);
    }

    [Fact]
    public void AddOutbox_UseTenantBrokerRouter_RegistersSingletonRouter()
    {
        var services = new ServiceCollection();
        var router = Substitute.For<ITenantBrokerRouter>();
        services.AddOutbox(o => o.UseTenantBrokerRouter(router));

        using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<ITenantBrokerRouter>().Should().BeSameAs(router);
    }

    [Fact]
    public void AddOutboxDispatcher_InvalidLeaseRenewalInterval_ThrowsOptionsValidationException()
    {
        var services = new ServiceCollection();
        services.AddOutboxDispatcher(o => o.LeaseRenewalInterval = TimeSpan.Zero);

        using var provider = services.BuildServiceProvider();
        var act = () => _ = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        act.Should().Throw<OptionsValidationException>();
    }

    [Fact]
    public void AddOutbox_WhenDefaultPublisherFactorySetDirectly_RegistersPublisher()
    {
        var services = new ServiceCollection();
        var pub = Substitute.For<IBrokerPublisher>();
        services.AddOutbox(options =>
        {
            options.DefaultPublisherFactory = _ => pub;
        });

        services.Any(s => s.ServiceType == typeof(IBrokerPublisher)).Should().BeTrue();
        var provider = services.BuildServiceProvider();
        provider.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(pub);
    }

    [Fact]
    public void AddOutbox_ValidatesOutboxDispatcherOptions()
    {
        var services = new ServiceCollection();
        services.AddOutbox();
        services.Configure<OutboxDispatcherOptions>(o => o.BatchSize = -5);

        var provider = services.BuildServiceProvider();
        var act = () => _ = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        act.Should().Throw<OptionsValidationException>();
    }

    [Fact]
    public void AddOutbox_ValidatesOutboxRuntimeOptions()
    {
        var services = new ServiceCollection();
        services.AddOutbox();
        services.Configure<OutboxRuntimeOptions>(o => o.SchemaName = "invalid!schema");

        var provider = services.BuildServiceProvider();
        var act = () => _ = provider.GetRequiredService<IOptions<OutboxRuntimeOptions>>().Value;
        act.Should().Throw<OptionsValidationException>();
    }

    [Fact]
    public void AddOutboxDispatcher_ValidatesOutboxDispatcherOptions()
    {
        var services = new ServiceCollection();
        services.AddOutboxDispatcher(o => o.BatchSize = -5);

        var provider = services.BuildServiceProvider();
        var act = () => _ = provider.GetRequiredService<IOptions<OutboxDispatcherOptions>>().Value;
        act.Should().Throw<OptionsValidationException>();
    }

    [Fact]
    public void AddOutboxDiagnostics_Helper_Is_Idempotent()
    {
        var services = new ServiceCollection();
        OutboxServiceCollectionInternals.AddOutboxDiagnostics(services);
        OutboxServiceCollectionInternals.AddOutboxDiagnostics(services);

        var provider = services.BuildServiceProvider();

        var metrics = provider.GetRequiredService<global::EricksonLopez.Outbox.Diagnostics.OutboxMetrics>();
        metrics.Should().NotBeNull();

        var sanitizer = provider.GetRequiredService<global::EricksonLopez.Outbox.Diagnostics.IErrorSanitizer>();
        sanitizer.Should().NotBeNull();
    }

    [Fact]
    public void AddOutboxCleanupService_WhenNullServices_ThrowsArgumentNullException()
    {
        Action act = () => OutboxHealthCheckExtensions.AddOutboxCleanupService(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddOutboxCleanupService_WithNullAction_DefaultsEnabledToTrue_AndRegistersHostedService()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOutboxCleanupService();

        var provider = services.BuildServiceProvider();
        var opt = provider.GetRequiredService<IOptions<OutboxCleanupOptions>>().Value;
        opt.Enabled.Should().BeTrue();

        var hosted = provider.GetServices<IHostedService>();
        hosted.Should().ContainSingle(s => s is OutboxCleanupService);
    }

    [Fact]
    public void AddOutboxCleanupService_WithAction_ConfiguresOptions_AndRegistersHostedService()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOutboxCleanupService(opt =>
        {
            opt.Enabled = false;
            opt.RetentionPeriod = TimeSpan.FromDays(30);
        });

        var provider = services.BuildServiceProvider();
        var opt = provider.GetRequiredService<IOptions<OutboxCleanupOptions>>().Value;
        opt.Enabled.Should().BeFalse();
        opt.RetentionPeriod.Should().Be(TimeSpan.FromDays(30));

        var hosted = provider.GetServices<IHostedService>();
        hosted.Should().ContainSingle(s => s is OutboxCleanupService);
    }

    [Fact]
    public void AddOutbox_And_AddOutboxDispatcher_PreRegisteredPublisherRoutesOnlyCollectorAndIdempotency_Covered()
    {
        // 1. Pre-registered IBrokerPublisher BEFORE AddOutbox() without DefaultPublisherFactory is picked up by IBrokerSelector
        var prePub = Substitute.For<IBrokerPublisher>();
        var sPre = new ServiceCollection();
        sPre.AddSingleton(prePub);
        sPre.AddOutbox();
        using (var spPre = sPre.BuildServiceProvider())
        {
            var sel = spPre.GetRequiredService<IBrokerSelector>();
            var msg = new OutboxMessage(Guid.NewGuid(), "any", default, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
            sel.GetPublisher(msg).Should().BeSameAs(prePub);
        }

        // 2. Routes-only without default publisher registers SelectorBrokerPublisher as IBrokerPublisher
        var routePub = Substitute.For<IBrokerPublisher>();
        var sRoutesOnly = new ServiceCollection();
        sRoutesOnly.AddOutbox(o => o.Route("orders").ToPublisher(routePub));
        using (var spRoutes = sRoutesOnly.BuildServiceProvider())
        {
            var pub = spRoutes.GetRequiredService<IBrokerPublisher>();
            pub.Should().BeOfType<SelectorBrokerPublisher>();
        }

        // 3. No pre-registered & no factory -> IBrokerSelector.GetPublisher throws because defaultPublisher is null
        var sNoPub = new ServiceCollection();
        sNoPub.AddSingleton(Substitute.For<IOutboxRepository>());
        sNoPub.AddSingleton(Substitute.For<IOutboxSerializer>());
        sNoPub.AddSingleton(Substitute.For<IOutboxMessageTypeResolver>());
        sNoPub.AddOutbox();
        using (var spNoPub = sNoPub.BuildServiceProvider())
        {
            var sel = spNoPub.GetRequiredService<IBrokerSelector>();
            var msg = new OutboxMessage(Guid.NewGuid(), "any", default, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, 0, 0, null);
            Action getPub = () => sel.GetPublisher(msg);
            getPub.Should().Throw<InvalidOperationException>();

            // Collector & PreCommitFlusher resolve same ScopedOutboxCollector instance; Accessor registered
            using var scope = spNoPub.CreateScope();
            var collector = scope.ServiceProvider.GetRequiredService<ScopedOutboxCollector>();
            scope.ServiceProvider.GetRequiredService<IOutboxCollector>().Should().BeSameAs(collector);
            scope.ServiceProvider.GetRequiredService<IOutboxPreCommitFlusher>().Should().BeSameAs(collector);
        }

        // 4. AddOutboxDispatcher called twice after AddOutbox registers OutboxDispatcherBackgroundService ONCE (not duplicated!)
        var sDisp = new ServiceCollection();
        sDisp.AddLogging();
        sDisp.AddOutbox(o => o.UseBroker(_ => prePub));
        sDisp.AddOutboxDispatcher();
        sDisp.AddOutboxDispatcher(o => o.BatchSize = 25);
        sDisp.Any(d => d.ServiceType == typeof(IOutboxDispatchContextAccessor)).Should().BeTrue();
        sDisp.Count(d => d.ServiceType == typeof(IHostedService) && d.ImplementationFactory is not null).Should().Be(1);
    }
}

