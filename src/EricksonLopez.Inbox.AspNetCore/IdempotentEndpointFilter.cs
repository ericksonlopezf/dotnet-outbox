// Copyright © Erickson Lopez. MIT License.
using System.Threading.Tasks;
using EricksonLopez.Inbox.Persistence;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Inbox.AspNetCore;

/// <summary>
/// Provides an ASP.NET Core Minimal API endpoint filter that enforces two-phase HTTP request idempotency via the <c>Idempotency-Key</c> header.
/// </summary>
public sealed class IdempotentEndpointFilter : IEndpointFilter
{
    /// <summary>
    /// Specifies the maximum allowed character length for the HTTP idempotency key header.
    /// </summary>
    public const int MaxIdempotencyKeyLength = 128;

    /// <summary>
    /// Specifies the HTTP response header name emitted when a previously completed idempotent request is replayed without re-executing the endpoint.
    /// </summary>
    public const string ReplayHeaderName = "X-Idempotent-Replayed";

    private readonly string _headerName;

    /// <summary>
    /// Initializes a new instance of the <see cref="IdempotentEndpointFilter"/> class.
    /// </summary>
    /// <param name="headerName">The idempotency header name (default: <c>Idempotency-Key</c>).</param>
    public IdempotentEndpointFilter(string headerName = "Idempotency-Key")
    {
        _headerName = string.IsNullOrWhiteSpace(headerName) ? "Idempotency-Key" : headerName;
    }

    /// <summary>
    /// Executes the ASP.NET Core endpoint filter, enforcing two-phase idempotency when the configured idempotency header is present.
    /// </summary>
    /// <param name="context">The invocation context for the current HTTP request.</param>
    /// <param name="next">The delegate representing the remainder of the endpoint filter pipeline.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) filter execution.
    /// The result contains the endpoint result, a <c>400 Bad Request</c> or <c>409 Conflict</c> JSON error response,
    /// or <c>204 No Content</c> with <see cref="ReplayHeaderName"/> when a completed request is replayed.
    /// </returns>
    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var httpContext = context.HttpContext;
        if (!httpContext.Request.Headers.TryGetValue(_headerName, out var keyValues) || string.IsNullOrWhiteSpace(keyValues))
        {
            return await next(context).ConfigureAwait(false);
        }

        var idempotencyKey = keyValues.ToString().Trim();
        if (idempotencyKey.Length > MaxIdempotencyKeyLength)
        {
            return Results.Json(
                new InboxEndpointErrorResponse(
                    "InvalidIdempotencyKey",
                    $"Header '{_headerName}' must not exceed {MaxIdempotencyKeyLength} characters."),
                InboxAspNetCoreJsonSerializerContext.Default.InboxEndpointErrorResponse,
                statusCode: StatusCodes.Status400BadRequest);
        }

        var inboxFilter = httpContext.RequestServices.GetService<IInboxConsumerFilter>();
        if (inboxFilter is null)
        {
            return await next(context).ConfigureAwait(false);
        }

        var basePath = string.IsNullOrEmpty(httpContext.Request.Path.Value) ? "HttpEndpoint" : httpContext.Request.Path.Value;
        var endpointName = string.IsNullOrEmpty(httpContext.Request.Method)
            ? basePath
            : $"{httpContext.Request.Method}:{basePath}";

        if (httpContext.Request.Headers.TryGetValue("X-Tenant-Id", out var tenantValues) && !string.IsNullOrWhiteSpace(tenantValues))
        {
            endpointName = $"tenant:{tenantValues.ToString().Trim()}:{endpointName}";
        }

        var transaction = httpContext.RequestServices.GetService<IInboxTransactionContext>();

        object? result = null;
        bool handled;
        try
        {
            handled = await inboxFilter.ExecuteIdempotentlyAsync(
                messageId: idempotencyKey,
                consumerName: endpointName,
                handler: async _ =>
                {
                    result = await next(context).ConfigureAwait(false);
                },
                transaction: transaction,
                cancellationToken: httpContext.RequestAborted).ConfigureAwait(false);
        }
        catch (InboxMessageInProgressException)
        {
            return Results.Json(
                new InboxEndpointErrorResponse(
                    "IdempotentRequestInProgress",
                    $"A request with {_headerName} '{idempotencyKey}' is currently in progress."),
                InboxAspNetCoreJsonSerializerContext.Default.InboxEndpointErrorResponse,
                statusCode: StatusCodes.Status409Conflict);
        }

        if (!handled)
        {
            httpContext.Response.Headers[ReplayHeaderName] = "true";
            return Results.NoContent();
        }

        return result;
    }
}
