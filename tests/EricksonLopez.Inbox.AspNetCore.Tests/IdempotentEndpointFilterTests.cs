// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Inbox.Persistence;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Inbox.AspNetCore.Tests;

[Trait("Category", "Unit")]
public sealed class IdempotentEndpointFilterTests
{
    [Fact]
    public async Task Constructor_DefaultAndInvalidHeaders_InitializeCleanly()
    {
        var filters = new[]
        {
            new IdempotentEndpointFilter(),
            new IdempotentEndpointFilter(null!),
            new IdempotentEndpointFilter(string.Empty),
            new IdempotentEndpointFilter("   ")
        };

        foreach (var f in filters)
        {
            f.Should().NotBeNull();
            var inboxFilter = Substitute.For<IInboxConsumerFilter>();
            inboxFilter.ExecuteIdempotentlyAsync(
                Arg.Any<string>(),
                Arg.Any<string>(),
                Arg.Any<Func<CancellationToken, ValueTask>>(),
                Arg.Any<IInboxTransactionContext?>(),
                Arg.Any<CancellationToken>())
                .Returns(callInfo => InvokeHandlerAsync(callInfo.ArgAt<Func<CancellationToken, ValueTask>>(2)));

            var services = new ServiceCollection().AddSingleton(inboxFilter).BuildServiceProvider();
            var ctx = CreateContext(services);
            ctx.HttpContext.Request.Headers["Idempotency-Key"] = "fallback-key";

            var result = await f.InvokeAsync(ctx, _ => ValueTask.FromResult<object?>("ok"));
            result.Should().Be("ok");
            await inboxFilter.Received(1).ExecuteIdempotentlyAsync(
                "fallback-key",
                Arg.Any<string>(),
                Arg.Any<Func<CancellationToken, ValueTask>>(),
                Arg.Any<IInboxTransactionContext?>(),
                Arg.Any<CancellationToken>());
        }
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, "")]
    [InlineData(true, "   ")]
    public async Task InvokeAsync_MissingOrWhitespaceHeader_ExecutesNextWithoutCallingInboxFilter(bool setHeader, string? headerValue)
    {
        var filter = new IdempotentEndpointFilter();
        var inboxFilter = Substitute.For<IInboxConsumerFilter>();
        var services = new ServiceCollection().AddSingleton(inboxFilter).BuildServiceProvider();
        var context = CreateContext(services);

        if (setHeader)
        {
            context.HttpContext.Request.Headers["Idempotency-Key"] = headerValue;
        }

        var executed = false;
        var result = await filter.InvokeAsync(context, _ =>
        {
            executed = true;
            return ValueTask.FromResult<object?>("DirectSuccess");
        });

        executed.Should().BeTrue();
        result.Should().Be("DirectSuccess");
        _ = inboxFilter.DidNotReceiveWithAnyArgs().ExecuteIdempotentlyAsync(default!, default!, default!, default, default);
    }

    [Fact]
    public async Task InvokeAsync_OversizedIdempotencyKey_Returns400BadRequest()
    {
        var filter = new IdempotentEndpointFilter("X-Custom-Idem");
        var inboxFilter = Substitute.For<IInboxConsumerFilter>();
        var services = new ServiceCollection().AddLogging().AddSingleton(inboxFilter).BuildServiceProvider();
        var context = CreateContext(services);
        context.HttpContext.Response.Body = new MemoryStream();
        context.HttpContext.Request.Headers["X-Custom-Idem"] = new string('k', 129);

        var nextCalled = false;
        var result = await filter.InvokeAsync(context, _ =>
        {
            nextCalled = true;
            return ValueTask.FromResult<object?>("ok");
        });

        nextCalled.Should().BeFalse();
        var statusResult = result.Should().BeAssignableTo<IStatusCodeHttpResult>().Subject;
        statusResult.StatusCode.Should().Be(StatusCodes.Status400BadRequest);

        var httpResult = result.Should().BeAssignableTo<IResult>().Subject;
        await httpResult.ExecuteAsync(context.HttpContext);
        context.HttpContext.Response.Body.Position = 0;
        using var doc = await JsonDocument.ParseAsync(context.HttpContext.Response.Body);
        doc.RootElement.GetProperty("error").GetString().Should().Be("InvalidIdempotencyKey");
        doc.RootElement.GetProperty("message").GetString().Should().Contain("X-Custom-Idem").And.Contain("128");
    }

    [Fact]
    public async Task InvokeAsync_ExactMaxLengthIdempotencyKey_IsAccepted()
    {
        var filter = new IdempotentEndpointFilter();
        var services = new ServiceCollection().AddInMemoryInbox().AddLogging().BuildServiceProvider();
        var context = CreateContext(services);
        context.HttpContext.Request.Method = "POST";
        context.HttpContext.Request.Path = "/api/payments";
        context.HttpContext.Request.Headers["Idempotency-Key"] = new string('a', 128);

        var result = await filter.InvokeAsync(context, _ => ValueTask.FromResult<object?>("PaymentAccepted"));
        result.Should().Be("PaymentAccepted");
    }

    [Fact]
    public async Task InvokeAsync_MissingInboxFilterService_ExecutesNextDirectly()
    {
        var filter = new IdempotentEndpointFilter();
        var services = new ServiceCollection().BuildServiceProvider();
        var context = CreateContext(services);
        context.HttpContext.Request.Headers["Idempotency-Key"] = "key-1";

        var result = await filter.InvokeAsync(context, _ => ValueTask.FromResult<object?>("NoFilterSuccess"));
        result.Should().Be("NoFilterSuccess");
    }

    [Fact]
    public async Task InvokeAsync_ScopesConsumerKeyByTenantMethodAndPath_AndForwardsTransaction()
    {
        var filter = new IdempotentEndpointFilter();
        var inboxFilter = Substitute.For<IInboxConsumerFilter>();
        var tx = Substitute.For<IInboxTransactionContext>();
        string? capturedConsumer = null;
        IInboxTransactionContext? capturedTx = null;

        inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedConsumer = callInfo.ArgAt<string>(1);
                capturedTx = callInfo.ArgAt<IInboxTransactionContext?>(3);
                return InvokeHandlerAsync(callInfo.ArgAt<Func<CancellationToken, ValueTask>>(2));
            });

        var services = new ServiceCollection()
            .AddSingleton(inboxFilter)
            .AddSingleton(tx)
            .BuildServiceProvider();

        var context = CreateContext(services);
        context.HttpContext.Request.Method = "POST";
        context.HttpContext.Request.Path = "/api/orders";
        context.HttpContext.Request.Headers["Idempotency-Key"] = "  key-tenant-1  ";
        context.HttpContext.Request.Headers["X-Tenant-Id"] = " acme ";

        var result = await filter.InvokeAsync(context, _ => ValueTask.FromResult<object?>("OrderCreated"));

        result.Should().Be("OrderCreated");
        capturedConsumer.Should().Be("tenant:acme:POST:/api/orders");
        capturedTx.Should().BeSameAs(tx);
    }

    [Fact]
    public async Task InvokeAsync_NullPathAndEmptyMethod_UsesHttpEndpointFallback()
    {
        var filter = new IdempotentEndpointFilter();
        var inboxFilter = Substitute.For<IInboxConsumerFilter>();
        string? capturedConsumer = null;

        inboxFilter.ExecuteIdempotentlyAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<Func<CancellationToken, ValueTask>>(),
            Arg.Any<IInboxTransactionContext?>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedConsumer = callInfo.ArgAt<string>(1);
                return InvokeHandlerAsync(callInfo.ArgAt<Func<CancellationToken, ValueTask>>(2));
            });

        var services = new ServiceCollection().AddSingleton(inboxFilter).BuildServiceProvider();
        var context = CreateContext(services);
        context.HttpContext.Request.Method = string.Empty;
        context.HttpContext.Request.Path = new PathString(null);
        context.HttpContext.Request.Headers["Idempotency-Key"] = "key-fallback";

        var result = await filter.InvokeAsync(context, _ => ValueTask.FromResult<object?>("Handled"));
        result.Should().Be("Handled");
        capturedConsumer.Should().Be("HttpEndpoint");
    }

    [Fact]
    public async Task InvokeAsync_ConcurrentInProgressRequest_CatchesExceptionAndReturns409Conflict()
    {
        var filter = new IdempotentEndpointFilter();
        var services = new ServiceCollection().AddInMemoryInbox().AddLogging().BuildServiceProvider();

        var insideFirstRequest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishFirstRequest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var ctx1 = CreateContext(services);
        ctx1.HttpContext.Request.Method = "POST";
        ctx1.HttpContext.Request.Path = "/api/transfers";
        ctx1.HttpContext.Request.Headers["Idempotency-Key"] = "tx-key-409";

        var firstRequestTask = filter.InvokeAsync(ctx1, async _ =>
        {
            insideFirstRequest.TrySetResult();
            await finishFirstRequest.Task;
            return "TransferDone";
        }).AsTask();

        await insideFirstRequest.Task;

        // Concurrent duplicate request while first request is still in-flight -> 409 Conflict!
        var ctx2 = CreateContext(services);
        ctx2.HttpContext.Response.Body = new MemoryStream();
        ctx2.HttpContext.Request.Method = "POST";
        ctx2.HttpContext.Request.Path = "/api/transfers";
        ctx2.HttpContext.Request.Headers["Idempotency-Key"] = "tx-key-409";

        var concurrentResult = await filter.InvokeAsync(ctx2, _ => ValueTask.FromResult<object?>("ShouldNotRun"));
        var conflictStatus = concurrentResult.Should().BeAssignableTo<IStatusCodeHttpResult>().Subject;
        conflictStatus.StatusCode.Should().Be(StatusCodes.Status409Conflict);

        var conflictHttpResult = concurrentResult.Should().BeAssignableTo<IResult>().Subject;
        await conflictHttpResult.ExecuteAsync(ctx2.HttpContext);
        ctx2.HttpContext.Response.Body.Position = 0;
        using var conflictDoc = await JsonDocument.ParseAsync(ctx2.HttpContext.Response.Body);
        conflictDoc.RootElement.GetProperty("error").GetString().Should().Be("IdempotentRequestInProgress");
        conflictDoc.RootElement.GetProperty("message").GetString().Should().Contain("Idempotency-Key").And.Contain("tx-key-409");

        finishFirstRequest.TrySetResult();
        (await firstRequestTask).Should().Be("TransferDone");

        // Subsequent request after completion -> 204 No Content + X-Idempotent-Replayed: true!
        var ctx3 = CreateContext(services);
        ctx3.HttpContext.Request.Method = "POST";
        ctx3.HttpContext.Request.Path = "/api/transfers";
        ctx3.HttpContext.Request.Headers["Idempotency-Key"] = "tx-key-409";

        var replayResult = await filter.InvokeAsync(ctx3, _ => ValueTask.FromResult<object?>("ShouldNotRun"));
        var noContentStatus = replayResult.Should().BeAssignableTo<IStatusCodeHttpResult>().Subject;
        noContentStatus.StatusCode.Should().Be(StatusCodes.Status204NoContent);
        ctx3.HttpContext.Response.Headers["X-Idempotent-Replayed"].ToString().Should().Be("true");
    }

    [Fact]
    public async Task RequireIdempotency_RouteHandlerAndRouteGroup_RegisterFilterAndValidateNulls()
    {
        Action nullRouteHandler = () => ((RouteHandlerBuilder)null!).RequireIdempotency();
        nullRouteHandler.Should().Throw<ArgumentNullException>().WithParameterName("builder");

        Action nullRouteGroup = () => ((RouteGroupBuilder)null!).RequireIdempotency();
        nullRouteGroup.Should().Throw<ArgumentNullException>().WithParameterName("builder");

        var app = WebApplication.Create();
        app.MapPost("/single", () => "ok").RequireIdempotency("X-Idem");
        var group = app.MapGroup("/grp").RequireIdempotency();
        group.MapPost("/item", () => "ok");

        var endpoints = ((IEndpointRouteBuilder)app).DataSources.SelectMany(ds => ds.Endpoints).ToList();
        endpoints.Should().HaveCount(2);

        var sp = new ServiceCollection().AddInMemoryInbox().AddLogging().BuildServiceProvider();

        // First call succeeds, second call returns 204 No Content with X-Idempotent-Replayed: true
        for (int i = 0; i < 2; i++)
        {
            var http = new DefaultHttpContext { RequestServices = sp };
            http.Request.Method = "POST";
            http.Request.Path = "/single";
            http.Request.Headers["X-Idem"] = "k-1";
            await endpoints[0].RequestDelegate!(http);

            if (i == 1)
            {
                http.Response.StatusCode.Should().Be(StatusCodes.Status204NoContent);
                http.Response.Headers["X-Idempotent-Replayed"].ToString().Should().Be("true");
            }
        }

        // Group endpoint also enforces idempotency via RouteGroupBuilder.RequireIdempotency
        for (int i = 0; i < 2; i++)
        {
            var http = new DefaultHttpContext { RequestServices = sp };
            http.Request.Method = "POST";
            http.Request.Path = "/grp/item";
            http.Request.Headers["Idempotency-Key"] = "grp-k-1";
            await endpoints[1].RequestDelegate!(http);

            if (i == 1)
            {
                http.Response.StatusCode.Should().Be(StatusCodes.Status204NoContent);
                http.Response.Headers["X-Idempotent-Replayed"].ToString().Should().Be("true");
            }
        }
    }

    private static async ValueTask<bool> InvokeHandlerAsync(Func<CancellationToken, ValueTask> handler)
    {
        await handler(CancellationToken.None).ConfigureAwait(false);
        return true;
    }

    private static TestEndpointFilterInvocationContext CreateContext(IServiceProvider? serviceProvider = null)
    {
        var httpContext = new DefaultHttpContext
        {
            RequestServices = serviceProvider ?? new ServiceCollection().BuildServiceProvider()
        };

        return new TestEndpointFilterInvocationContext(httpContext);
    }

    private sealed class TestEndpointFilterInvocationContext : EndpointFilterInvocationContext
    {
        public TestEndpointFilterInvocationContext(HttpContext httpContext)
        {
            HttpContext = httpContext;
        }

        public override HttpContext HttpContext { get; }

        public override IList<object?> Arguments { get; } = new List<object?>();

        public override T GetArgument<T>(int index) => (T)Arguments[index]!;
    }
}
