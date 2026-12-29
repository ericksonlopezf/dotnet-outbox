// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Dapr.Client;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Dapr;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Dapr.Tests;

public sealed class DaprBrokerPublisherTests
{
    [Fact]
    public void Constructor_NullDaprClient_ThrowsArgumentNullException()
    {
        var act = () => new DaprBrokerPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("daprClient");
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task Constructor_DefaultPubsubName_WhenNullOrWhitespace(string? pubsubName)
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client, pubsubName!);

        var payload = Encoding.UTF8.GetBytes("{\"id\":1}");
        var message = new OutboxMessage(
            Guid.NewGuid(), "test.topic", payload, null, null,
            ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null,
            OutboxMessageStatus.Pending, 0, null);

        var metadata = new OutboxMessageMetadata(null, null, "test.topic", Array.Empty<MetadataEntry>());
        var context = new DispatchContext(CancellationToken.None, 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);
        result.Success.Should().BeTrue();

        await client.Received(1).PublishByteEventAsync(
            "pubsub",
            "test.topic",
            Arg.Is<ReadOnlyMemory<byte>>(m => m.ToArray().SequenceEqual(payload)),
            "application/json",
            Arg.Is<Dictionary<string, string>>(d => d["messageId"] == message.Id.ToString()),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public void BrokerSystemName_ReturnsDapr()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client);

        publisher.BrokerSystemName.Should().Be("dapr");
    }

    [Fact]
    public async Task PublishRawAsync_NullMessage_ThrowsArgumentNullException()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client);
        var metadata = new OutboxMessageMetadata(null, null, "test", Array.Empty<MetadataEntry>());
        var context = new DispatchContext(CancellationToken.None, 1);

        Func<Task> act = async () => await publisher.PublishRawAsync(null!, metadata, context);
        (await act.Should().ThrowAsync<ArgumentNullException>()).WithParameterName("message");
    }

    [Fact]
    public async Task PublishRawAsync_ValidJsonMessage_PublishesRawBytesToDaprWithMessageIdAndAllMetadata()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client, "my-pubsub");
        using var cts = new CancellationTokenSource();

        var msgId = Guid.NewGuid();
        var payload = Encoding.UTF8.GetBytes("{\"orderId\":\"12345\"}");
        var message = new OutboxMessage(
            msgId,
            "orders.created",
            payload,
            "corr-1",
            "caus-1",
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-dapr-1"
        };

        var metadata = new OutboxMessageMetadata("corr-1", "caus-1", "orders.created", new[] { new MetadataEntry("customKey", "customVal") });
        var context = new DispatchContext(cts.Token, attempt: 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);

        result.Success.Should().BeTrue();
        await client.Received(1).PublishByteEventAsync(
            "my-pubsub",
            "orders.created",
            Arg.Is<ReadOnlyMemory<byte>>(m => m.ToArray().SequenceEqual(payload)),
            "application/json",
            Arg.Is<Dictionary<string, string>>(d =>
                d["messageId"] == msgId.ToString() &&
                d["cloudevent.id"] == msgId.ToString() &&
                d["correlationId"] == "corr-1" &&
                d["causationId"] == "caus-1" &&
                d["x-tenant-id"] == "tenant-dapr-1" &&
                d["customKey"] == "customVal"),
            cts.Token);
    }

    [Fact]
    public async Task PublishRawAsync_BinaryProtobufOrMessagePackPayload_PublishesRawBytesWithoutJsonParseException()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client, "binary-pubsub");

        byte[] binaryPayload = [0xFF, 0x08, 0x96, 0x01, 0x12, 0x04, 0xDE, 0xAD, 0xBE, 0xEF];
        var msgId = Guid.NewGuid();
        var message = new OutboxMessage(
            msgId,
            "orders.binary.v1",
            binaryPayload,
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        var metadata = new OutboxMessageMetadata(null, null, "orders.binary.v1", Array.Empty<MetadataEntry>());
        var result = await publisher.PublishRawAsync(message, metadata, new DispatchContext(CancellationToken.None, 1));

        result.Success.Should().BeTrue();
        await client.Received(1).PublishByteEventAsync(
            "binary-pubsub",
            "orders.binary.v1",
            Arg.Is<ReadOnlyMemory<byte>>(m => m.ToArray().SequenceEqual(binaryPayload)),
            "application/octet-stream",
            Arg.Is<Dictionary<string, string>>(d =>
                d["messageId"] == msgId.ToString() &&
                d["rawPayload"] == "true"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_EmptyMetadata_IncludesMessageIdAndOmitsCorrelationOrCausationKeys()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client, "my-pubsub");

        var payload = Encoding.UTF8.GetBytes("{\"orderId\":\"12345\"}");
        var message = new OutboxMessage(
            Guid.NewGuid(),
            "orders.created",
            payload,
            null,
            null,
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        var metadata = new OutboxMessageMetadata(null, null, "orders.created", Array.Empty<MetadataEntry>());
        var context = new DispatchContext(CancellationToken.None, attempt: 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);

        result.Success.Should().BeTrue();
        await client.Received(1).PublishByteEventAsync(
            "my-pubsub",
            "orders.created",
            Arg.Any<ReadOnlyMemory<byte>>(),
            "application/json",
            Arg.Is<Dictionary<string, string>>(d =>
                d["messageId"] == message.Id.ToString() &&
                !d.ContainsKey("correlationId") &&
                !d.ContainsKey("causationId")),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_CancellationRequested_ReturnsFailAndRetryWithoutIncrementingRetryCount()
    {
        var client = Substitute.For<DaprClient>();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        client.PublishByteEventAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<string>(),
            Arg.Any<Dictionary<string, string>>(),
            Arg.Any<CancellationToken>())
            .Returns<Task>(_ => throw new OperationCanceledException(cts.Token));

        var publisher = new DaprBrokerPublisher(client, "my-pubsub");

        var payload = Encoding.UTF8.GetBytes("{\"orderId\":\"12345\"}");
        var message = new OutboxMessage(
            Guid.NewGuid(), "orders.created", payload, null, null,
            ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null,
            OutboxMessageStatus.Pending, 0, null);

        var metadata = new OutboxMessageMetadata(null, null, "orders.created", Array.Empty<MetadataEntry>());
        var context = new DispatchContext(cts.Token, attempt: 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeFalse();
        result.Error.Should().BeOfType<OperationCanceledException>();
    }

    [Fact]
    public async Task PublishRawAsync_DaprThrowsException_ReturnsFailAndRetry()
    {
        var client = Substitute.For<DaprClient>();
        client.PublishByteEventAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<string>(),
            Arg.Any<Dictionary<string, string>>(),
            Arg.Any<CancellationToken>())
            .Returns<Task>(_ => throw new InvalidOperationException("Dapr sidecar unavailable"));

        var publisher = new DaprBrokerPublisher(client, "my-pubsub");

        var payload = Encoding.UTF8.GetBytes("{\"orderId\":\"12345\"}");
        var message = new OutboxMessage(
            Guid.NewGuid(),
            "orders.created",
            payload,
            "corr-1",
            "caus-1",
            ReadOnlyMemory<byte>.Empty,
            DateTimeOffset.UtcNow,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null);

        var metadata = new OutboxMessageMetadata("corr-1", "caus-1", "orders.created", Array.Empty<MetadataEntry>());
        var context = new DispatchContext(CancellationToken.None, attempt: 1);

        var result = await publisher.PublishRawAsync(message, metadata, context);

        result.Success.Should().BeFalse();
        result.ShouldRetry.Should().BeTrue();
        result.IncrementRetryCount.Should().BeTrue();
    }

    [Fact]
    public void AddDaprBrokerPublisher_NullServices_ThrowsArgumentNullException()
    {
        Action act = () => DaprOutboxExtensions.AddDaprBrokerPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddDaprBrokerPublisher_RegistersServiceInContainer()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<DaprClient>());
        services.AddDaprBrokerPublisher("custom-pubsub");

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetService<IBrokerPublisher>();

        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<DaprBrokerPublisher>();
    }

    [Fact]
    public void AddDaprBrokerPublisher_WithDefaultPubsubName_RegistersServiceInContainer()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<DaprClient>());
        services.AddDaprBrokerPublisher();

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetService<IBrokerPublisher>();

        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<DaprBrokerPublisher>();
    }

    [Fact]
    public void UseDapr_NullOptions_ThrowsArgumentNullException()
    {
        Action act = () => DaprOutboxExtensions.UseDapr(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("options");
    }

    [Fact]
    public void UseDapr_ConfiguresBrokerFactory()
    {
        var services = new ServiceCollection();
        var options = (OutboxOptions)Activator.CreateInstance(typeof(OutboxOptions), BindingFlags.NonPublic | BindingFlags.Instance, null, [services], null)!;
        var returned = options.UseDapr("custom-pubsub");

        returned.Should().BeSameAs(options);

        services.AddSingleton(Substitute.For<DaprClient>());
        var sp = services.BuildServiceProvider();

        var factoryProp = typeof(OutboxOptions).GetProperty("DefaultPublisherFactory", BindingFlags.NonPublic | BindingFlags.Instance);
        var factory = (Func<IServiceProvider, IBrokerPublisher>?)factoryProp!.GetValue(options);
        factory.Should().NotBeNull();
        var publisher = factory!(sp);
        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<DaprBrokerPublisher>();
    }

    [Fact]
    public void UseDapr_WithDefaultPubsubName_ConfiguresBrokerFactory()
    {
        var services = new ServiceCollection();
        var options = (OutboxOptions)Activator.CreateInstance(typeof(OutboxOptions), BindingFlags.NonPublic | BindingFlags.Instance, null, [services], null)!;
        var returned = options.UseDapr();

        returned.Should().BeSameAs(options);

        services.AddSingleton(Substitute.For<DaprClient>());
        var sp = services.BuildServiceProvider();

        var factoryProp = typeof(OutboxOptions).GetProperty("DefaultPublisherFactory", BindingFlags.NonPublic | BindingFlags.Instance);
        var factory = (Func<IServiceProvider, IBrokerPublisher>?)factoryProp!.GetValue(options);
        factory.Should().NotBeNull();
        var publisher = factory!(sp);
        publisher.Should().NotBeNull();
        publisher.Should().BeOfType<DaprBrokerPublisher>();
    }

    [Fact]
    public async Task PublishRawAsync_MetadataPrecedenceCompanyIdContentTypesAndJsonSniffing_HandledCorrectly()
    {
        var client = Substitute.For<DaprClient>();
        var publisher = new DaprBrokerPublisher(client, "pubsub");

        // 1. Metadata overrides message CorrelationId, CausationId, TenantId, CompanyId; explicit content-type wins and omits rawPayload for application/json
        var msg = new OutboxMessage(
            Guid.NewGuid(), "orders.created", Encoding.UTF8.GetBytes("plain text"),
            "msg-corr", "msg-caus", ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = "msg-t",
            CompanyId = "msg-c"
        };
        var meta1 = new OutboxMessageMetadata(
            "meta-corr", "meta-caus", "orders.created",
            tenantId: "meta-t", companyId: "meta-c",
            entries: new[] { new MetadataEntry("content-type", "application/json") });

        (await publisher.PublishRawAsync(msg, meta1, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await client.Received(1).PublishByteEventAsync(
            "pubsub", "orders.created", Arg.Any<ReadOnlyMemory<byte>>(), "application/json",
            Arg.Is<Dictionary<string, string>>(d =>
                d["correlationId"] == "meta-corr" &&
                d["causationId"] == "meta-caus" &&
                d["x-tenant-id"] == "meta-t" &&
                d["x-company-id"] == "meta-c" &&
                !d.ContainsKey("rawPayload")),
            Arg.Any<CancellationToken>());

        // 2. Fallback to message.CompanyId and camelCase contentType; non-json adds rawPayload=true
        var meta2 = new OutboxMessageMetadata(null, null, "orders.created", entries: new[]
        {
            new MetadataEntry("content-type", "   "),
            new MetadataEntry("contentType", "application/cloudevents+json")
        });
        (await publisher.PublishRawAsync(msg, meta2, new DispatchContext(CancellationToken.None, 1))).Success.Should().BeTrue();
        await client.Received(1).PublishByteEventAsync(
            "pubsub", "orders.created", Arg.Any<ReadOnlyMemory<byte>>(), "application/cloudevents+json",
            Arg.Is<Dictionary<string, string>>(d =>
                d["x-company-id"] == "msg-c" &&
                d["rawPayload"] == "true"),
            Arg.Any<CancellationToken>());

        // 3. JSON token sniffing with leading whitespace for all JSON leading tokens vs non-JSON vs empty
        foreach (var jsonText in new[] { " \t\r\n [1]", "\"str\"", "true", "false", "null", "-5", "0", "9" })
        {
            var jsonMsg = new OutboxMessage(Guid.NewGuid(), "t", Encoding.UTF8.GetBytes(jsonText), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
            await publisher.PublishRawAsync(jsonMsg, default, new DispatchContext(CancellationToken.None, 1));
            await client.Received().PublishByteEventAsync("pubsub", "t", Arg.Is<ReadOnlyMemory<byte>>(m => m.ToArray().SequenceEqual(Encoding.UTF8.GetBytes(jsonText))), "application/json", Arg.Any<Dictionary<string, string>>(), Arg.Any<CancellationToken>());
        }

        foreach (var nonJsonText in new[] { "", "   ", "hello", "/path", ":colon", "a" })
        {
            var rawMsg = new OutboxMessage(Guid.NewGuid(), "t", Encoding.UTF8.GetBytes(nonJsonText), null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
            await publisher.PublishRawAsync(rawMsg, default, new DispatchContext(CancellationToken.None, 1));
            await client.Received().PublishByteEventAsync("pubsub", "t", Arg.Is<ReadOnlyMemory<byte>>(m => m.ToArray().SequenceEqual(Encoding.UTF8.GetBytes(nonJsonText))), "application/octet-stream", Arg.Is<Dictionary<string, string>>(d => d["rawPayload"] == "true"), Arg.Any<CancellationToken>());
        }

        // 4. AddDaprBrokerPublisher(null!) throws directly before calling DI extension
        var nullAct = () => DaprOutboxExtensions.AddDaprBrokerPublisher(null!);
        nullAct.Should().Throw<ArgumentNullException>().WithParameterName("services").Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");
    }
}
