// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Inbox.Configuration;
using EricksonLopez.Inbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Inbox.Core;

/// <summary>
/// Provides the default two-phase lease-fenced implementation of <see cref="IInboxConsumerFilter"/> backed by an <see cref="IInboxStore"/>.
/// </summary>
public sealed class DefaultInboxConsumerFilter : IInboxConsumerFilter
{
    private readonly IInboxStore _inboxStore;
    private readonly InboxOptions _options;
    private readonly ILogger<DefaultInboxConsumerFilter> _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Creates a two-phase inbox consumer filter, falling back to default <see cref="InboxOptions"/>,
    /// <see cref="NullLogger{T}.Instance"/>, and <see cref="TimeProvider.System"/> when optional dependencies are <see langword="null"/>.
    /// </summary>
    /// <param name="inboxStore">Required persistent inbox store backing lease acquisition and completion.</param>
    /// <param name="options">Optional lease/TTL settings; defaults to <see cref="InboxOptions"/> when <see langword="null"/>.</param>
    /// <param name="logger">Optional diagnostic logger; defaults to <see cref="NullLogger{T}.Instance"/> when <see langword="null"/>.</param>
    /// <param name="timeProvider">Optional clock used for lease expiration timestamps; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="inboxStore"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public DefaultInboxConsumerFilter(
        IInboxStore inboxStore,
        IOptions<InboxOptions>? options = null,
        ILogger<DefaultInboxConsumerFilter>? logger = null,
        TimeProvider? timeProvider = null)
    {
        _inboxStore = inboxStore ?? throw new ArgumentNullException(nameof(inboxStore));
        _options = options?.Value ?? new InboxOptions();
        _logger = logger ?? NullLogger<DefaultInboxConsumerFilter>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Creates a two-phase inbox consumer filter with default <see cref="InboxOptions"/> and an explicit logger.
    /// </summary>
    /// <param name="inboxStore">Required persistent inbox store backing lease acquisition and completion.</param>
    /// <param name="logger">Diagnostic logger (falls back to <see cref="NullLogger{T}.Instance"/> if <see langword="null"/> at runtime).</param>
    /// <param name="timeProvider">Optional clock for lease expiration timestamps; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="inboxStore"/> is <see langword="null"/>.</exception>
    public DefaultInboxConsumerFilter(
        IInboxStore inboxStore,
        ILogger<DefaultInboxConsumerFilter> logger,
        TimeProvider? timeProvider = null)
        : this(inboxStore, options: null, logger, timeProvider)
    {
    }

    /// <inheritdoc/>
    public async ValueTask<bool> ExecuteIdempotentlyAsync(
        string messageId,
        string consumerName,
        Func<CancellationToken, ValueTask> handler,
        IInboxTransactionContext? transaction = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        ArgumentNullException.ThrowIfNull(consumerName);
        ArgumentNullException.ThrowIfNull(handler);

        var now = _timeProvider.GetUtcNow();
        var leaseDuration = _options.ClaimLeaseDuration;
        var entry = new InboxEntry(
            messageId,
            consumerName,
            now,
            InboxEntryStatus.InProgress,
            now.Add(leaseDuration));

        var claimResult = await _inboxStore
            .TryClaimAsync(entry, leaseDuration, transaction, cancellationToken)
            .ConfigureAwait(false);

        if (claimResult == InboxClaimResult.AlreadyCompleted)
        {
            _logger.LogInformation(
                "Duplicate message detected in inbox: MessageId='{MessageId}', Consumer='{ConsumerName}'. Skipping execution.",
                messageId,
                consumerName);
            return false;
        }

        if (claimResult == InboxClaimResult.AlreadyInProgress)
        {
            _logger.LogWarning(
                "Concurrent in-progress message detected in inbox: MessageId='{MessageId}', Consumer='{ConsumerName}'. Rejecting concurrent delivery.",
                messageId,
                consumerName);
            throw new InboxMessageInProgressException(messageId, consumerName);
        }

        try
        {
            await handler(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await _inboxStore
                    .ReleaseAsync(messageId, consumerName, transaction, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception releaseEx)
            {
                _logger.LogWarning(
                    releaseEx,
                    "Failed to release in-progress inbox claim after handler exception: MessageId='{MessageId}', Consumer='{ConsumerName}'.",
                    messageId,
                    consumerName);
            }

            throw;
        }

        await _inboxStore
            .CompleteAsync(messageId, consumerName, transaction, cancellationToken)
            .ConfigureAwait(false);

        return true;
    }
}
