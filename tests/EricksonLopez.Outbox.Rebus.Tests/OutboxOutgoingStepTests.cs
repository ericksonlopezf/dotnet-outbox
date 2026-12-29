// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Contracts;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Rebus;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Rebus.Config;
using Rebus.Injection;
using Rebus.Messages;
using Rebus.Pipeline;
using Rebus.Pipeline.Send;
using Rebus.Transport;
using Xunit;

namespace EricksonLopez.Outbox.Rebus.Tests;

public sealed class OutboxOutgoingStepTests
{
    private static readonly string[] TestDestination = ["test-queue"];

    [OutboxMessage("rebus.order.created")]
    public sealed record RebusOrderMessage(string OrderId);

    [Fact]
    public void Constructor_NullArguments_ThrowsArgumentNullException()
    {
        var act1 = () => new OutboxOutgoingStep((IOutbox)null!);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("outbox");

        var act2 = () => new OutboxOutgoingStep((IServiceScopeFactory)null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("scopeFactory");
    }

    [Fact]
    public async Task Process_NullParameters_ThrowsArgumentNullException()
    {
        var outbox = Substitute.For<IOutbox>();
        var step = new OutboxOutgoingStep(outbox);

        var act1 = () => step.Process(null!, () => Task.CompletedTask);
        (await act1.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("context");

        var context = new OutgoingStepContext(
            new Message(new Dictionary<string, string>(), new RebusOrderMessage("123")),
            Substitute.For<ITransactionContext>(),
            new DestinationAddresses(TestDestination));

        var act2 = () => step.Process(context, null!);
        (await act2.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("next");
    }

    [Fact]
    public async Task Process_WithTransactionContext_StoresConcreteBodyInOutbox_ForwardsHeadersAndDestinations_AndShortCircuitsNext()
    {
        var outbox = Substitute.For<IOutbox>();
        var step = new OutboxOutgoingStep(outbox);

        var txContext = Substitute.For<IOutboxTransactionContext>();
        var body = new RebusOrderMessage("order-456");
        var headers = new Dictionary<string, string>
        {
            [Headers.MessageId] = "rbs-msg-01",
            [Headers.CorrelationId] = "rbs-corr-01",
            [Headers.InReplyTo] = "rbs-cause-01",
            ["x-tenant"] = "t-01"
        };
        var message = new Message(headers, body);

        var rebusTx = Substitute.For<ITransactionContext>();
        var items = new ConcurrentDictionary<string, object>();
        rebusTx.Items.Returns(items);

        var context = new OutgoingStepContext(
            message,
            rebusTx,
            new DestinationAddresses(TestDestination));

        context.Save(txContext);

        bool nextCalled = false;
        await step.Process(context, () =>
        {
            nextCalled = true;
            return Task.CompletedTask;
        });

        nextCalled.Should().BeFalse("storing in transactional outbox must short-circuit SendOutgoingMessageStep");
        await outbox.Received(1).StoreAsync<RebusOrderMessage>(
            body,
            txContext,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.CorrelationId == "rbs-corr-01" &&
                m.CausationId == "rbs-cause-01" &&
                m.GetValue(Headers.MessageId) == "rbs-msg-01" &&
                m.GetValue("x-tenant") == "t-01" &&
                m.GetValue("rbs2-destinations") == "test-queue"),
            null,
            CancellationToken.None);
    }

    [Fact]
    public async Task Process_WithServiceScopeFactoryAndAmbientTransactionAgainstRealDefaultOutbox_ResolvesScopedOutboxSafely()
    {
        var repository = new FakeOutboxRepository();
        var resolver = new InMemoryMessageTypeResolver([("rebus.order.created", typeof(RebusOrderMessage))]);
        var serializer = new DefaultOutboxJsonSerializer();
        var runtimeOptions = Microsoft.Extensions.Options.Options.Create(new OutboxRuntimeOptions { ThrowOnUnregisteredType = true });
        var accessor = new AmbientOutboxTransactionContextAccessor();

        var services = new ServiceCollection();
        services.AddSingleton<IOutboxTransactionContextAccessor>(accessor);
        services.AddScoped<IOutbox>(_ => new DefaultOutbox(repository, serializer, resolver, runtimeOptions, new OutboxMetrics()));

        await using var sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true
        });

        var step = new OutboxOutgoingStep(sp.GetRequiredService<IServiceScopeFactory>(), accessor);
        var txContext = Substitute.For<IOutboxTransactionContext>();
        var body = new RebusOrderMessage("order-scoped-999");
        var message = new Message(new Dictionary<string, string>(), body);

        var rebusTx = Substitute.For<ITransactionContext>();
        rebusTx.Items.Returns(new ConcurrentDictionary<string, object>());
        var context = new OutgoingStepContext(message, rebusTx, new DestinationAddresses(["orders-queue", "audit-queue"]));

        bool nextCalled = false;
        using (accessor.BeginScope(txContext))
        {
            await step.Process(context, () =>
            {
                nextCalled = true;
                return Task.CompletedTask;
            });
        }

        nextCalled.Should().BeFalse();
        var pending = repository.Inner.GetPending();
        pending.Should().ContainSingle();
        pending[0].MessageType.Should().Be("rebus.order.created");
        Encoding.UTF8.GetString(pending[0].Payload.Span).Should().Contain("order-scoped-999");
        Encoding.UTF8.GetString(pending[0].Headers.Span).Should().Contain("orders-queue;audit-queue");
    }

    [Fact]
    public async Task Process_WithTransactionContextButNullMessageBody_CallsNextWithoutStoring()
    {
        var outbox = Substitute.For<IOutbox>();
        var step = new OutboxOutgoingStep(outbox);

        var txContext = Substitute.For<IOutboxTransactionContext>();
        var message = (Message)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(Message));

        var rebusTx = Substitute.For<ITransactionContext>();
        var items = new ConcurrentDictionary<string, object>();
        rebusTx.Items.Returns(items);

        var context = new OutgoingStepContext(
            message,
            rebusTx,
            new DestinationAddresses(TestDestination));

        context.Save(txContext);

        bool nextCalled = false;
        await step.Process(context, () =>
        {
            nextCalled = true;
            return Task.CompletedTask;
        });

        nextCalled.Should().BeTrue();
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task Process_WithoutTransactionContext_CallsNextWithoutStoring()
    {
        var outbox = Substitute.For<IOutbox>();
        var step = new OutboxOutgoingStep(outbox);

        var body = new RebusOrderMessage("order-456");
        var message = new Message(new Dictionary<string, string>(), body);

        var rebusTx = Substitute.For<ITransactionContext>();
        var items = new ConcurrentDictionary<string, object>();
        rebusTx.Items.Returns(items);

        var context = new OutgoingStepContext(
            message,
            rebusTx,
            new DestinationAddresses(TestDestination));

        bool nextCalled = false;
        await step.Process(context, () =>
        {
            nextCalled = true;
            return Task.CompletedTask;
        });

        nextCalled.Should().BeTrue();
        outbox.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public void EnableTransactionalOutbox_NullParameters_ThrowsArgumentNullException()
    {
        var configurer = (OptionsConfigurer)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(OptionsConfigurer));
        var outbox = Substitute.For<IOutbox>();

        var act1 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(null!, outbox);
        act1.Should().Throw<ArgumentNullException>().WithParameterName("configurer");

        var act2 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(configurer, (IOutbox)null!);
        act2.Should().Throw<ArgumentNullException>().WithParameterName("outbox");

        var act3 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(configurer, (IServiceProvider)null!);
        act3.Should().Throw<ArgumentNullException>().WithParameterName("serviceProvider");

        var act4 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(configurer, (IServiceScopeFactory)null!);
        act4.Should().Throw<ArgumentNullException>().WithParameterName("scopeFactory");

        var services = new ServiceCollection();
        using var sp = services.BuildServiceProvider();
        var emptySp = Substitute.For<IServiceProvider>();
        var act5 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(null!, emptySp);
        act5.Should().Throw<ArgumentNullException>().WithParameterName("configurer");

        var act6 = () => RebusOutboxConfigurationExtensions.EnableTransactionalOutbox(null!, sp.GetRequiredService<IServiceScopeFactory>());
        act6.Should().Throw<ArgumentNullException>().WithParameterName("configurer");
    }

    [Fact]
    public void EnableTransactionalOutbox_DecoratesPipeline_WithOutboxOrServiceProvider()
    {
        var injectionist = new Injectionist();
        var options = (global::Rebus.Config.Options)System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(typeof(global::Rebus.Config.Options));
        var configurer = (OptionsConfigurer)Activator.CreateInstance(typeof(OptionsConfigurer), BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance, null, [options, injectionist], null)!;

        var services = new ServiceCollection();
        services.AddScoped(_ => Substitute.For<IOutbox>());
        services.AddSingleton<IOutboxTransactionContextAccessor, AmbientOutboxTransactionContextAccessor>();
        using var sp = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        var rawPipeline = Substitute.For<IPipeline>();
        injectionist.Register<IPipeline>(_ => rawPipeline);

        configurer.EnableTransactionalOutbox(sp);

        var resolution = injectionist.Get<IPipeline>();
        var resolved = resolution.GetType().GetProperty("Instance", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(resolution)
                    ?? resolution.GetType().GetProperty("Value", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(resolution);

        resolved.Should().NotBeNull();
        resolved.Should().NotBeSameAs(rawPipeline);
        resolved.Should().BeOfType<PipelineStepInjector>();

        // Direct IOutbox overload also decorates IPipeline
        var injectionist2 = new Injectionist();
        var configurer2 = (OptionsConfigurer)Activator.CreateInstance(typeof(OptionsConfigurer), BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance, null, [options, injectionist2], null)!;
        var rawPipeline2 = Substitute.For<IPipeline>();
        injectionist2.Register<IPipeline>(_ => rawPipeline2);
        configurer2.EnableTransactionalOutbox(Substitute.For<IOutbox>());

        var resolution2 = injectionist2.Get<IPipeline>();
        var resolved2 = resolution2.GetType().GetProperty("Instance", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(resolution2)
                     ?? resolution2.GetType().GetProperty("Value", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(resolution2);
        resolved2.Should().BeOfType<PipelineStepInjector>();
    }

    [Fact]
    public async Task Process_WhenBothContextAndAmbientTransactionExist_PrefersContextAndSkipsNullHeaderValues()
    {
        var outbox = Substitute.For<IOutbox>();
        var accessor = new AmbientOutboxTransactionContextAccessor();
        var step = new OutboxOutgoingStep(outbox, accessor);

        var explicitTx = Substitute.For<IOutboxTransactionContext>();
        var ambientTx = Substitute.For<IOutboxTransactionContext>();
        var body = new RebusOrderMessage("precedence-1");
        var headers = new Dictionary<string, string>
        {
            ["x-valid"] = "yes",
            ["x-null"] = null!
        };
        var message = new Message(headers, body);
        var rebusTx = Substitute.For<ITransactionContext>();
        rebusTx.Items.Returns(new ConcurrentDictionary<string, object>());
        var context = new OutgoingStepContext(message, rebusTx, new DestinationAddresses(TestDestination));
        context.Save(explicitTx);

        using (accessor.BeginScope(ambientTx))
        {
            await step.Process(context, () => Task.CompletedTask);
        }

        await outbox.Received(1).StoreAsync<RebusOrderMessage>(
            body,
            explicitTx,
            Arg.Is<OutboxMessageMetadata>(m =>
                m.GetValue("x-valid") == "yes" &&
                m.GetValue("x-null") == null),
            null,
            CancellationToken.None);
    }
}
