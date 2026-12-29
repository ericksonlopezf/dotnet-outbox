// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using FsCheck.Xunit;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Diagnostics;

public class DefaultErrorSanitizerTests
{
    [Fact]
    public void Sanitize_ValidException_ReturnsExceptionMessage()
    {
        var sanitizer = new DefaultErrorSanitizer();
        var ex = new InvalidOperationException("Database connection timeout occurred");

        var result = sanitizer.Sanitize(ex);

        result.Should().Be("Database connection timeout occurred");
    }

    [Fact]
    public void Sanitize_NullException_ThrowsArgumentNullException()
    {
        var sanitizer = new DefaultErrorSanitizer();

        var act = () => sanitizer.Sanitize((Exception)null!);

        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("exception");
    }

    [Property]
    public bool Sanitize_AnyExceptionMessage_PreservesMessageExactly(string rawMessage)
    {
        var message = rawMessage ?? string.Empty;
        var sanitizer = new DefaultErrorSanitizer();
        var ex = new InvalidOperationException(message);

        var sanitized = sanitizer.Sanitize(ex);

        return sanitized == ex.Message;
    }

    [Fact]
    public void Sanitize_RedactsRedisEmptyUserUriAzureSasQuotedSemicolonBasicAuthAndAggregateExceptions()
    {
        var sanitizer = new DefaultErrorSanitizer();

        var redisAndSas = "Failed redis://:RedisPass99@cache.local:6379 and SharedAccessSignature sr=sb://bus.local&sig=MySasSig%2B99%3D&se=123";
        var clean1 = sanitizer.Sanitize(redisAndSas);
        clean1.Should().NotContain("RedisPass99");
        clean1.Should().NotContain("MySasSig");

        var quotedConnStr = "Server=sql.local;Password=\"My;Semi;Secret99\";User Id=sa;Pwd='Single;Semi;Secret88';";
        var clean2 = sanitizer.Sanitize(quotedConnStr);
        clean2.Should().NotContain("My;Semi;Secret99");
        clean2.Should().NotContain("Single;Semi;Secret88");
        clean2.Should().Contain("User Id=sa");

        var basicAuth = "HTTP 401 Authorization: Basic dXNlcjpTdXBlclNlY3JldA== and Basic YWRtaW46cGFzc3dvcmQ=";
        var clean3 = sanitizer.Sanitize(basicAuth);
        clean3.Should().NotContain("dXNlcjpTdXBlclNlY3JldA==");
        clean3.Should().NotContain("YWRtaW46cGFzc3dvcmQ=");

        // Plain English phrase starting with "Basic " must not suffer false-positive redaction
        sanitizer.Sanitize("Basic validation failed on http://localhost:8080/health")
            .Should().Be("Basic validation failed on http://localhost:8080/health");

        var agg = new AggregateException(
            new InvalidOperationException("Node 1 ok"),
            new InvalidOperationException("Host=db2;Password=AggInnerSecret77;"),
            new InvalidOperationException("Wrapper", new InvalidOperationException("amqp://app:AmqpInnerSecret66@broker:5672")));
        var cleanAgg = sanitizer.Sanitize(agg);
        cleanAgg.Should().NotContain("AggInnerSecret77");
        cleanAgg.Should().NotContain("AmqpInnerSecret66");
    }

    [Fact]
    public void Sanitize_ExactRedactionFormatsAggregateDeduplicationEmptyMessagesAndDepthLimit_HandledCorrectly()
    {
        var sanitizer = new DefaultErrorSanitizer();

        sanitizer.Sanitize(string.Empty).Should().BeEmpty();
        sanitizer.Sanitize("sig=abc123&x=1").Should().Be("sig=***REDACTED***&x=1");
        sanitizer.Sanitize("Server=a;Password=pw1;").Should().Be("Server=a;Password=***REDACTED***;");
        sanitizer.Sanitize("Bearer tok_123").Should().Be("Bearer ***REDACTED***");
        sanitizer.Sanitize("Authorization: Basic dXNlcjpwYXNz").Should().Be("Basic ***REDACTED***");
        sanitizer.Sanitize("amqp://user:secret@host:5672").Should().Be("amqp://user:***REDACTED***@host:5672");
        sanitizer.Sanitize("{\"password\":\"s3cr3t\"}").Should().Be("{\"password\":\"***REDACTED***\"}");

        // Empty outer message skips separator; empty inner skips separator
        var emptyOuter = new InvalidOperationException("", new InvalidOperationException("inner-only"));
        sanitizer.Sanitize(emptyOuter).Should().Be("inner-only");
        var emptyInner = new InvalidOperationException("outer-only", new InvalidOperationException(""));
        sanitizer.Sanitize(emptyInner).Should().Be("outer-only");
        sanitizer.Sanitize(new InvalidOperationException("outer", new InvalidOperationException("inner"))).Should().Be("outer ---> inner");

        // AggregateException with non-appending outer message verifies deduplication, empty inner skip, and " ---> " separator
        var agg = new NonAppendingAggregateException("Outer failure: inner-a",
            new InvalidOperationException("inner-a"),
            new InvalidOperationException(""),
            new InvalidOperationException("inner-b"));
        sanitizer.Sanitize(agg).Should().Be("Outer failure: inner-a ---> inner-b");

        var aggEmptyOuter = new NonAppendingAggregateException("", new InvalidOperationException("first"), new InvalidOperationException("second"));
        sanitizer.Sanitize(aggEmptyOuter).Should().Be("first ---> second");

        // Depth limit = 16: chain of 18 exceptions stops before depth 17 (depth 16 inner is NOT traversed!)
        Exception chain = new InvalidOperationException("depth-18-tail", new InvalidOperationException("depth-19-dropped"));
        for (int d = 17; d >= 0; d--)
        {
            chain = new InvalidOperationException($"depth-{d}", chain);
        }

        var sanitizedChain = sanitizer.Sanitize(chain);
        sanitizedChain.Should().Contain("depth-16");
        sanitizedChain.Should().NotContain("depth-17");
    }

    private sealed class NonAppendingAggregateException(string msg, params Exception[] inner) : AggregateException(msg, inner)
    {
        public override string Message { get; } = msg;
    }
}



