// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Outbox.Dispatcher;

/// <summary>
/// Orchestrates the Outbox Dispatcher lifecycle as a .NET BackgroundService.
/// </summary>
/// <remarks>
/// <para>
/// Architecture:
/// 1. A single <see cref="AdaptivePoller"/> feeds messages into the <see cref="OutboxChannel"/>.
/// 2. <c>N</c> consumer tasks (<c>N =</c> <see cref="OutboxDispatcherOptions.MaxDegreeOfParallelism"/>)
/// drain the channel concurrently.
/// </para>
/// <para>
/// Backpressure: if consumers are slower than the poller, the bounded channel fills up and
/// the poller pauses on <c>WriteAsync</c> until a slot becomes available, preventing unbounded memory growth.
/// </para>
/// </remarks>
internal sealed class OutboxDispatcherBackgroundService : BackgroundService
{
    private readonly ILogger<OutboxDispatcherBackgroundService> _logger;
    private readonly AdaptivePoller _poller;
    private readonly OutboxChannel _channel;
    private readonly OutboxDispatcherOptions _options;
    private readonly TimeProvider _timeProvider;

    public OutboxDispatcherBackgroundService(
        ILogger<OutboxDispatcherBackgroundService> logger,
        AdaptivePoller poller,
        OutboxChannel channel,
        IOptions<OutboxDispatcherOptions> options,
        TimeProvider timeProvider)
    {
        _logger = logger;
        _poller = poller;
        _channel = channel;
        _options = options.Value;
        _timeProvider = timeProvider;
    }

    // Volatile int: 0 = stopped, 1 = running.
    // Using int instead of bool for consistent NativeAOT behavior on ARM.
    private volatile int _isRunning;
    private TaskCompletionSource<bool> _startedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Gets a value indicating whether the dispatcher's execute loop is currently active.
    /// </summary>
    /// <remarks>
    /// This property is used by the outbox health check to report the current state of the dispatcher.
    /// </remarks>
    public bool IsRunning => _isRunning == 1;

    /// <summary>
    /// Waits asynchronously and deterministically until the background service has completed its initialization and entered its execution loop.
    /// </summary>
    internal async ValueTask<bool> WaitForRunningAsync(CancellationToken cancellationToken = default)
    {
        if (IsRunning)
        {
            return true;
        }

        var tcs = Volatile.Read(ref _startedTcs);
        return await tcs.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var currentTcs = Volatile.Read(ref _startedTcs);
        if (currentTcs.Task.IsCompleted)
        {
            currentTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _startedTcs, currentTcs);
        }

        Interlocked.Exchange(ref _isRunning, 1);
        currentTcs.TrySetResult(true);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var executionToken = linkedCts.Token;

        try
        {
            _logger.DispatcherStarting(
                _options.MaxDegreeOfParallelism,
                _options.BatchSize,
                _options.UseAdaptivePolling);

            // Spawn N consumer tasks (parallel publish workers)
            int consumerCount = Math.Max(1, _options.MaxDegreeOfParallelism);
            var consumerTasks = new List<Task>(consumerCount);

            for (int i = 0; i < consumerCount; i++)
            {
                var consumerId = i;
                consumerTasks.Add(Task.Run(async () =>
                {
                    _logger.DispatcherConsumerStarted(consumerId);
                    // Stryker disable all : Loop termination check per ADR-013
                    while (!executionToken.IsCancellationRequested)
                    // Stryker restore all
                    {
                        try
                        {
                            await _channel.ProcessMessagesAsync(executionToken).ConfigureAwait(false);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            _logger.DispatcherConsumerCrashed(ex, consumerId);
                            // Stryker disable all : Dispatcher crash backoff delay per ADR-013
                            await Task.Delay(TimeSpan.FromMilliseconds(5000), _timeProvider, executionToken).ConfigureAwait(false);
                            // Stryker restore all
                        }
                    }

                    _logger.DispatcherConsumerStopped(consumerId);
                }, CancellationToken.None));
            }

            // Single poller task (feeds the shared channel)
            var pollTask = Task.Run(async () =>
            {
                try
                {
                    await _poller.StartPollingAsync(executionToken).ConfigureAwait(false);
                }
                finally
                {
                    if (!executionToken.IsCancellationRequested)
                    {
                        linkedCts.Cancel();
                    }
                }
            }, CancellationToken.None);

            // Wait for all tasks to complete (they stop when executionToken is cancelled)
            await Task.WhenAll([pollTask, .. consumerTasks]).ConfigureAwait(false);

            _logger.DispatcherStopped();
        }
        finally
        {
            Interlocked.Exchange(ref _isRunning, 0);
            Volatile.Write(
                ref _startedTcs,
                new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        }
    }
}



