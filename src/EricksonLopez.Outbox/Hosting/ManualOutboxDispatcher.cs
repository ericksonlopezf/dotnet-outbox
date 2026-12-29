// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Hosting;

/// <summary>
/// Provides the ability to manually dispatch messages instead of relying on the background poller.
/// </summary>
/// <remarks>
/// <para>
/// This service is particularly useful in serverless environments or for scenarios where dispatching
/// must be triggered via an external signal (e.g., a Web API call or Cron Job).
/// </para>
/// <para>
/// The dispatcher operates synchronously in its trigger but executes asynchronously.
/// </para>
/// </remarks>
public sealed class ManualOutboxDispatcher
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IBrokerPublisher _publisher;
    private readonly IOutboxMessageTypeResolver _typeResolver;

    /// <summary>
    /// Initializes a new instance of the <see cref="ManualOutboxDispatcher"/> class.
    /// </summary>
    /// <param name="serviceProvider">The dependency injection service provider.</param>
    /// <param name="publisher">The broker publisher responsible for transmitting messages.</param>
    /// <param name="typeResolver">The resolver used to map message aliases to concrete CLR types.</param>
    /// <exception cref="ArgumentNullException">Any of <paramref name="serviceProvider"/>, <paramref name="publisher"/>, or <paramref name="typeResolver"/> is <see langword="null"/>.</exception>
    public ManualOutboxDispatcher(
        IServiceProvider serviceProvider,
        IBrokerPublisher publisher,
        IOutboxMessageTypeResolver typeResolver)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _publisher = publisher ?? throw new ArgumentNullException(nameof(publisher));
        _typeResolver = typeResolver ?? throw new ArgumentNullException(nameof(typeResolver));
    }

    /// <summary>
    /// Fetches up to the specified number of pending messages and dispatches them immediately.
    /// </summary>
    /// <param name="repository">The outbox repository from which pending messages are fetched.</param>
    /// <param name="batchSize">The maximum number of messages to fetch and dispatch in this run.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the number of messages successfully dispatched.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="repository"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="batchSize"/> is zero or negative.</exception>
    public async Task<int> DispatchPendingAsync(
        IOutboxRepository repository,
        int batchSize = 50,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(repository);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var messages = await repository.FetchPendingAsync(batchSize, cancellationToken).ConfigureAwait(false);
        if (messages.Count == 0)
        {
            return 0;
        }

        var dlqRepository = _serviceProvider.GetService(typeof(IDeadLetterRepository)) as IDeadLetterRepository;
        var errorSanitizer = (_serviceProvider.GetService(typeof(IErrorSanitizer)) as IErrorSanitizer) ?? new DefaultErrorSanitizer();
        var dispatcherOptions = (_serviceProvider.GetService(typeof(IOptions<OutboxDispatcherOptions>)) as IOptions<OutboxDispatcherOptions>)?.Value;
        var brokerSelector = _serviceProvider.GetService(typeof(IBrokerSelector)) as IBrokerSelector;
        var dispatchContextAccessor = _serviceProvider.GetService(typeof(IOutboxDispatchContextAccessor)) as IOutboxDispatchContextAccessor;
        var tenantBrokerRouter = _serviceProvider.GetService(typeof(ITenantBrokerRouter)) as ITenantBrokerRouter;
        int maxRetryCount = dispatcherOptions?.MaxRetryCount ?? 10;

        var dispatched = new List<OutboxMessage>(messages.Count);

        try
        {
            foreach (var message in messages)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                // Resolve the CLR type from the stored alias
                var clrType = _typeResolver.Resolve(message.MessageType);
                if (clrType is null)
                {
                    var unknownError = $"Unknown message type: {message.MessageType}";
                    if (dlqRepository is not null)
                    {
                        var dlqMsg = DeadLetterMessage.FromOutboxMessage(message, message.RetryCount, "Fatal failure", unknownError);
                        try
                        {
                            await dlqRepository.InsertAsync(dlqMsg, default, cancellationToken).ConfigureAwait(false);
                        }
                        catch
                        {
                            // Ensure outbox row still transitions to dead-lettered if DLQ persistence fails.
                        }
                    }

                    await repository.MarkAsFailedAsync(
                        new[] { message },
                        unknownError,
                        isDeadLetter: true,
                        cancellationToken).ConfigureAwait(false);
                    continue;
                }

                Dictionary<string, string>? headers = null;
                if (!message.Headers.IsEmpty)
                {
                    try
                    {
                        headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                        OutboxChannel.ParseHeadersFast(message.Headers.Span, headers);
                    }
                    catch (Exception ex)
                    {
                        var headerError = errorSanitizer.Sanitize(new InvalidOperationException("Failed to deserialize headers", ex));
                        if (dlqRepository is not null)
                        {
                            var dlqMsg = DeadLetterMessage.FromOutboxMessage(message, message.RetryCount, "Fatal failure", headerError);
                            try
                            {
                                await dlqRepository.InsertAsync(dlqMsg, default, cancellationToken).ConfigureAwait(false);
                            }
                            catch
                            {
                                // Ensure outbox row still transitions to dead-lettered if DLQ persistence fails.
                            }
                        }

                        await repository.MarkAsFailedAsync(
                            new[] { message },
                            headerError,
                            isDeadLetter: true,
                            cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                }

                var metadata = OutboxChannel.BuildMetadata(message, headers);
                var targetPublisher = ResolveTargetPublisher(message, brokerSelector);

                var executionPlane = !string.IsNullOrWhiteSpace(metadata.TenantId) || !string.IsNullOrWhiteSpace(metadata.CompanyId)
                    ? "TENANT"
                    : "CONTROL";
                using var dispatchScope = dispatchContextAccessor?.BeginScope(
                    new OutboxDispatchTenantContext(metadata.TenantId, metadata.CompanyId, executionPlane));

                var context = new DispatchContext(cancellationToken, attempt: message.RetryCount + 1, tenantBrokerRouter);
                DispatchResult result;
                try
                {
                    result = await targetPublisher.PublishRawAsync(message, metadata, context).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    result = DispatchResult.FailAndRetry(ex);
                }

                if (result.Success && !result.ShouldRetry)
                {
                    dispatched.Add(message);
                    continue;
                }

                if (result.Success && result.ShouldRetry)
                {
                    result = DispatchResult.FailFatal(new InvalidOperationException($"Publisher returned Success=true AND ShouldRetry=true for message {message.Id}."));
                }
                else if (!result.Success && result.Error is null)
                {
                    result = DispatchResult.FailFatal(new InvalidOperationException($"IBrokerPublisher returned default(DispatchResult) for {message.MessageType}."));
                }

                bool isMaxRetriesReached = (message.RetryCount + 1) >= maxRetryCount;
                bool shouldDeadLetter = !result.ShouldRetry || isMaxRetriesReached;

                if (!shouldDeadLetter && !result.IncrementRetryCount)
                {
                    await repository.ReleaseInFlightAsync(new[] { message }, deliverAt: null, cancellationToken).ConfigureAwait(false);
                    continue;
                }

                var sanitizedError = result.Error is not null ? errorSanitizer.Sanitize(result.Error) : "Dispatch failed";
                if (shouldDeadLetter && dlqRepository is not null)
                {
                    var reason = !result.ShouldRetry ? "Fatal failure" : "Max retries reached";
                    var dlqMsg = DeadLetterMessage.FromOutboxMessage(message, message.RetryCount, reason, sanitizedError);
                    try
                    {
                        await dlqRepository.InsertAsync(dlqMsg, default, cancellationToken).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Ensure outbox row still transitions to dead-lettered if DLQ persistence fails.
                    }
                }

                await repository.MarkAsFailedAsync(
                    new[] { message },
                    sanitizedError,
                    isDeadLetter: shouldDeadLetter,
                    cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (dispatched.Count > 0)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    using var graceCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    await repository.MarkAsDispatchedAsync(dispatched, graceCts.Token).ConfigureAwait(false);
                }
                else
                {
                    await repository.MarkAsDispatchedAsync(dispatched, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        return dispatched.Count;
    }

    private IBrokerPublisher ResolveTargetPublisher(OutboxMessage message, IBrokerSelector? brokerSelector)
    {
        if (brokerSelector is DefaultBrokerSelector defaultSelector)
        {
            return defaultSelector.TryGetRoutedPublisher(message, out var routed) && routed is not null
                ? routed
                : _publisher;
        }

        return brokerSelector is not null ? brokerSelector.GetPublisher(message) : _publisher;
    }
}





