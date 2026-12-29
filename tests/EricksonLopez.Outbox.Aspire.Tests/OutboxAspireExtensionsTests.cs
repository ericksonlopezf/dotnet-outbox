// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Aspire;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Aspire;

public sealed class OutboxAspireExtensionsTests
{
    private static readonly string[] ExpectedTags = ["ready", "outbox"];

    [Fact]
    public void AddOutbox_With_Null_Builder_Throws_ArgumentNullException()
    {
        var act = () => OutboxAspireExtensions.AddOutbox(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("builder");
    }

    [Fact]
    public void AddOutbox_With_Null_Configure_Registers_Outbox_And_ReadinessOnly_HealthCheck()
    {
        var builder = Substitute.For<IHostApplicationBuilder>();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IOutboxRepository>());
        builder.Services.Returns(services);

        var returned = builder.AddOutbox(null);
        returned.Should().BeSameAs(builder);

        using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<HealthCheckService>().Should().NotBeNull();
        var healthCheckOptions = provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value;

        var registration = healthCheckOptions.Registrations.FirstOrDefault(r => r.Name == "outbox");
        registration.Should().NotBeNull();
        registration!.FailureStatus.Should().Be(HealthStatus.Unhealthy);
        registration.Tags.Should().BeEquivalentTo(ExpectedTags);
        registration.Tags.Should().NotContain("live", "DB-dependent health checks must never carry Kubernetes liveness probe tags");

        var checkInstance = registration.Factory(provider);
        checkInstance.Should().BeOfType<OutboxHealthCheck>();
    }

    [Fact]
    public void AddOutbox_CalledTwice_DoesNotDuplicateHealthCheckRegistration()
    {
        var builder = Substitute.For<IHostApplicationBuilder>();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IOutboxRepository>());
        builder.Services.Returns(services);

        builder.AddOutbox();
        builder.AddOutbox();

        using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<HealthCheckService>().Should().NotBeNull();
        var healthCheckOptions = provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value;
        healthCheckOptions.Registrations.Count(r => r.Name == "outbox").Should().Be(1);
    }

    [Fact]
    public void AddOutbox_With_Configure_Delegate_Executes_Configuration()
    {
        var builder = Substitute.For<IHostApplicationBuilder>();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IOutboxRepository>());
        builder.Services.Returns(services);

        bool configureExecuted = false;
        var serializer = Substitute.For<IOutboxSerializer>();
        var typeResolver = Substitute.For<IOutboxMessageTypeResolver>();

        var returned = builder.AddOutbox(options =>
        {
            configureExecuted = true;
            options.UseSerializer(serializer);
            options.UseTypeResolver(typeResolver);
        });

        returned.Should().BeSameAs(builder);
        configureExecuted.Should().BeTrue();

        using var provider = services.BuildServiceProvider();
        var registeredSerializer = provider.GetService<IOutboxSerializer>();
        registeredSerializer.Should().BeSameAs(serializer);

        var healthCheckOptions = provider.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value;
        var registration = healthCheckOptions.Registrations.FirstOrDefault(r => r.Name == "outbox");
        registration.Should().NotBeNull();
        registration!.FailureStatus.Should().Be(HealthStatus.Unhealthy);
        registration.Tags.Should().BeEquivalentTo(ExpectedTags);
        registration.Tags.Should().NotContain("live");
    }
}
