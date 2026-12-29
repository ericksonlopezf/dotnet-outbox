// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.OpenTelemetry;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Diagnostics;

[Collection("ActivitySource")]
public sealed class OutboxW3CTracePropagatorTests
{
    private const string ValidTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    [Fact]
    public void InjectAndStartConsumerActivity_PropagatesW3CHeadersAndStopsSpanCleanlyOnDispose()
    {
        Activity? stoppedConsumerSpan = null;
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == OutboxActivitySource.SourceName || s.Name == "TestProducer",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                if (a.OperationName == "Outbox.Process")
                {
                    stoppedConsumerSpan = a;
                }
            }
        };
        ActivitySource.AddActivityListener(listener);

        using var producerSource = new ActivitySource("TestProducer");
        var headers = new Dictionary<string, string>();
        ActivityTraceId originalTraceId;

        using (var producerSpan = producerSource.StartActivity("OrderSubmit", ActivityKind.Server))
        {
            producerSpan.Should().NotBeNull();
            producerSpan!.TraceStateString = "vendor=erickson";
            producerSpan.SetBaggage("tenant.id", "t-100");
            originalTraceId = producerSpan.TraceId;

            OutboxW3CTracePropagator.InjectTraceHeaders(headers, producerSpan);
        }

        headers.Should().ContainKey(OutboxW3CTracePropagator.TraceParentHeader);
        headers[OutboxW3CTracePropagator.TraceStateHeader].Should().Be("vendor=erickson");
        headers[OutboxW3CTracePropagator.BaggageHeader].Should().Contain("tenant.id=t-100");

        using (var consumerSpan = OutboxW3CTracePropagator.StartConsumerActivity(
                   "order.created.v1",
                   "msg-01",
                   headers,
                   correlationId: "corr-01",
                   brokerSystemName: "kafka"))
        {
            consumerSpan.Should().NotBeNull();
            consumerSpan!.TraceId.Should().Be(originalTraceId);
            consumerSpan.GetBaggageItem("tenant.id").Should().Be("t-100");
            consumerSpan.GetTagItem("messaging.system").Should().Be("kafka");
            consumerSpan.GetTagItem("messaging.operation.name").Should().Be("process");
            consumerSpan.GetTagItem("messaging.operation.type").Should().Be("process");
            consumerSpan.GetTagItem("messaging.destination.name").Should().Be("order.created.v1");
            consumerSpan.GetTagItem("messaging.message.id").Should().Be("msg-01");
            consumerSpan.GetTagItem("messaging.message.conversation_id").Should().Be("corr-01");
        }

        // After exiting using block, Activity.Current must be null and consumer span must have stopped deterministically
        Activity.Current.Should().BeNull();
        stoppedConsumerSpan.Should().NotBeNull();
    }

    [Fact]
    public void TryExtractTraceContext_WithMalformedPercentEncodingInBaggage_DoesNotThrowUriFormatException()
    {
        var headers = new Dictionary<string, string>
        {
            ["TRACEPARENT"] = ValidTraceParent,
            ["TRACESTATE"] = "rojo=00f067aa0ba902b7",
            ["BAGGAGE"] = "badKey%ZZ=badVal%ZZ,trailing=100%,incomplete=%2,mixed=hello%20world%ZZ;prop=1,valid=a%2Bb,=emptyKey,noEquals"
        };

        var extracted = OutboxW3CTracePropagator.TryExtractTraceContext(headers, out var parentContext, out var baggage);

        extracted.Should().BeTrue();
        parentContext.TraceId.ToString().Should().Be("4bf92f3577b34da6a3ce929d0e0e4736");
        baggage.Should().Contain(kv => kv.Key == "badKey%ZZ" && kv.Value == "badVal%ZZ");
        baggage.Should().Contain(kv => kv.Key == "trailing" && kv.Value == "100%");
        baggage.Should().Contain(kv => kv.Key == "incomplete" && kv.Value == "%2");
        baggage.Should().Contain(kv => kv.Key == "mixed" && kv.Value == "hello world%ZZ");
        baggage.Should().Contain(kv => kv.Key == "valid" && kv.Value == "a+b");
    }

    [Fact]
    public void TryExtractTraceContext_WhenHeadersNullEmptyOrInvalid_ReturnsFalse()
    {
        OutboxW3CTracePropagator.TryExtractTraceContext(null, out _, out var baggage1).Should().BeFalse();
        baggage1.Should().BeEmpty();

        OutboxW3CTracePropagator.TryExtractTraceContext(new Dictionary<string, string>(), out _, out _).Should().BeFalse();

        var invalidHeaders = new Dictionary<string, string> { ["traceparent"] = "not-a-valid-w3c-traceparent" };
        OutboxW3CTracePropagator.TryExtractTraceContext(invalidHeaders, out _, out _).Should().BeFalse();
    }

    [Fact]
    public void InjectTraceHeaders_WhenHeadersNull_ThrowsArgumentNullException()
    {
        Action act = () => OutboxW3CTracePropagator.InjectTraceHeaders(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("headers");
    }

    [Fact]
    public void InjectTraceHeaders_WhenNoActiveActivity_LeavesHeadersUnmodified()
    {
        Activity.Current = null;
        var headers = new Dictionary<string, string>();
        OutboxW3CTracePropagator.InjectTraceHeaders(headers, activity: null);
        headers.Should().BeEmpty();
    }

    [Fact]
    public void StartConsumerActivity_InvalidArguments_ThrowsArgumentException()
    {
        Action act1 = () => OutboxW3CTracePropagator.StartConsumerActivity("", "msg-1");
        act1.Should().Throw<ArgumentException>();

        Action act2 = () => OutboxW3CTracePropagator.StartConsumerActivity("order.v1", "   ");
        act2.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void InjectTraceHeaders_WithAmbientActivityCurrentAndMixedBaggage_FormatsValidPairsOnly()
    {
        using var source = new ActivitySource("TestAmbientProducer");
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "TestAmbientProducer",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        var headers = new Dictionary<string, string>();
        using (var activity = source.StartActivity("AmbientOp"))
        {
            activity.Should().NotBeNull();
            activity!.AddBaggage("   ", "ignored");
            activity.AddBaggage("emptyVal", null);
            activity.AddBaggage("k1", "v 1");

            OutboxW3CTracePropagator.InjectTraceHeaders(headers);

            headers.Should().ContainKey(OutboxW3CTracePropagator.TraceParentHeader);
            headers[OutboxW3CTracePropagator.TraceParentHeader].Should().Be(activity.Id);
            headers.Should().NotContainKey(OutboxW3CTracePropagator.TraceStateHeader);
            headers[OutboxW3CTracePropagator.BaggageHeader].Should().Be("k1=v%201,emptyVal=");
        }

        // Only whitespace baggage keys should omit baggage header completely
        using var activityOnlyBlankBaggage = source.StartActivity("BlankBaggageOp");
        activityOnlyBlankBaggage.Should().NotBeNull();
        activityOnlyBlankBaggage!.AddBaggage(" ", "ignored");
        var headers2 = new Dictionary<string, string>();
        OutboxW3CTracePropagator.InjectTraceHeaders(headers2, activityOnlyBlankBaggage);
        headers2.Should().NotContainKey(OutboxW3CTracePropagator.BaggageHeader);

        // Explicit activity overrides a different ambient Activity.Current
        using var outer = source.StartActivity("OuterOp");
        using var inner = source.StartActivity("InnerOp");
        outer.Should().NotBeNull();
        inner.Should().NotBeNull();
        var explicitHeaders = new Dictionary<string, string>();
        OutboxW3CTracePropagator.InjectTraceHeaders(explicitHeaders, outer);
        explicitHeaders[OutboxW3CTracePropagator.TraceParentHeader].Should().Be(outer!.Id);
    }

    [Fact]
    public void TryExtractTraceContext_MissingWhitespaceAndRemoteFlag_HandledCorrectly()
    {
        var noTraceParent = new Dictionary<string, string> { ["other"] = "value" };
        OutboxW3CTracePropagator.TryExtractTraceContext(noTraceParent, out _, out _).Should().BeFalse();

        var whitespaceTraceParent = new Dictionary<string, string> { ["traceparent"] = "   " };
        OutboxW3CTracePropagator.TryExtractTraceContext(whitespaceTraceParent, out _, out _).Should().BeFalse();

        var whitespaceBaggage = new Dictionary<string, string>
        {
            ["traceparent"] = ValidTraceParent,
            ["baggage"] = "   "
        };
        OutboxW3CTracePropagator.TryExtractTraceContext(whitespaceBaggage, out var ctx, out var baggage).Should().BeTrue();
        ctx.IsRemote.Should().BeTrue();
        baggage.Should().BeEmpty();
    }

    [Fact]
    public void TryExtractTraceContext_BaggageFallbackDecoderAndHexBoundaries_DecodesAccurately()
    {
        var headers = new Dictionary<string, string>
        {
            ["traceparent"] = ValidTraceParent,
            ["baggage"] = "  ;ignored=1 , k1 = %61%66%41%46%30%39%C3%A9%ZZ , edge=%2F%3a%40%47%60%67%09%2/%3:%4@%4G%6`%6g%ZZ , pct=%%61%ZZ , end=%2a%Z"
        };

        var extracted = OutboxW3CTracePropagator.TryExtractTraceContext(headers, out _, out var baggage);

        extracted.Should().BeTrue();
        baggage.Should().NotContain(kv => kv.Key.Contains("ignored", StringComparison.Ordinal));
        baggage.Should().Contain(kv => kv.Key == "k1" && kv.Value == "afAF09\u00e9%ZZ");
        baggage.Should().Contain(kv => kv.Key == "edge" && kv.Value == "/:@G`g\t%2/%3:%4@%4G%6`%6g%ZZ");
        baggage.Should().Contain(kv => kv.Key == "pct" && kv.Value == "%a%ZZ");
        baggage.Should().Contain(kv => kv.Key == "end" && kv.Value == "*%Z");
    }

    [Fact]
    public void StartConsumerActivity_NoListenerAndNoParentAndDefaults_BehavesDeterministically()
    {
        // Without any listener listening to OutboxActivitySource, StartConsumerActivity returns null
        OutboxW3CTracePropagator.StartConsumerActivity("order.v1", "msg-nolistener").Should().BeNull();

        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == OutboxActivitySource.SourceName || s.Name == "AmbientCaller",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        using var callerSource = new ActivitySource("AmbientCaller");
        using var ambient = callerSource.StartActivity("CallerOp");
        ambient.Should().NotBeNull();

        // When headers has no parent, StartConsumerActivity parents to ambient Activity.Current (not default remote context)
        using var span = OutboxW3CTracePropagator.StartConsumerActivity("order.v2", "msg-2");
        span.Should().NotBeNull();
        span!.TraceId.Should().Be(ambient!.TraceId);
        span.GetTagItem("messaging.system").Should().Be(OutboxActivitySource.OutboxSystemName);
        span.GetTagItem("messaging.message.conversation_id").Should().BeNull();
    }
}
