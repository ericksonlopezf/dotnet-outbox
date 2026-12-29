// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;

namespace EricksonLopez.Outbox.Testing;

/// <summary>
/// Provides a fake <see cref="IBrokerPublisher"/> implementation designed for use in unit and integration tests.
/// </summary>
/// <remarks>
/// <para>
/// This fake captures all published messages in memory, allowing you to assert that specific messages
/// were dispatched during a test scenario without requiring a real message broker.
/// </para>
/// <para>
/// Usage example:
/// </para>
/// <code>
///   var fakeBroker = new FakeBrokerPublisher();
///   // ... configure DI with fakeBroker
///   fakeBroker.ShouldHavePublished("order.created.v1").Once();
/// </code>
/// </remarks>
public sealed class FakeBrokerPublisher : IBrokerPublisher
{
    private readonly ConcurrentQueue<PublishedRawMessage> _rawMessages = new();
    private bool _shouldFail;
    private Exception? _failureException;

    /// <summary>
    /// Gets all raw messages captured during the test execution.
    /// </summary>
    public IReadOnlyList<PublishedRawMessage> CapturedMessages => _rawMessages.ToArray();

    /// <summary>
    /// Configures the fake broker to simulate a failure result for subsequent publish calls.
    /// </summary>
    /// <param name="ex">The optional exception representing the failure. If not provided, a default <see cref="InvalidOperationException"/> is used.</param>
    /// <returns>The current <see cref="FakeBrokerPublisher"/> instance for chaining.</returns>
    public FakeBrokerPublisher WithFailure(Exception? ex = null)
    {
        _shouldFail = true;
        _failureException = ex ?? new InvalidOperationException("Simulated broker failure.");
        return this;
    }

    /// <summary>
    /// Configures the fake broker to return successful results, resetting any previous failure simulations.
    /// </summary>
    /// <returns>The current <see cref="FakeBrokerPublisher"/> instance for chaining.</returns>
    public FakeBrokerPublisher WithSuccess()
    {
        _shouldFail = false;
        _failureException = null;
        return this;
    }

    /// <summary>
    /// Captures a strongly-typed message envelope in memory (metadata only, with an empty payload) or simulates failure when configured.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="message">The message envelope containing payload and metadata.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the completed operation, containing <see cref="DispatchResult.Ok"/>
    /// or <see cref="DispatchResult.FailAndRetry(Exception)"/> when <see cref="WithFailure"/> is active.
    /// </returns>
    public ValueTask<DispatchResult> PublishAsync<T>(
        MessageEnvelope<T> message,
        DispatchContext context) where T : notnull
    {
        if (_shouldFail)
            return new ValueTask<DispatchResult>(DispatchResult.FailAndRetry(_failureException!));

        // We can't capture the strongly-typed payload without serialization;
        // for testing, the strongly-typed path stores metadata only.
        _rawMessages.Enqueue(new PublishedRawMessage(
            MessageType: message.Metadata.MessageType ?? typeof(T).Name,
            Payload: ReadOnlyMemory<byte>.Empty,
            Metadata: message.Metadata));

        return new ValueTask<DispatchResult>(DispatchResult.Ok());
    }

    /// <summary>
    /// Captures a batch of strongly-typed message envelopes in memory or simulates failure when configured.
    /// </summary>
    /// <typeparam name="T">The type of the message payload.</typeparam>
    /// <param name="messages">The read-only list of message envelopes to publish.</param>
    /// <param name="context">The context governing the dispatch operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the list of <see cref="DispatchResult"/> outcomes for each envelope in <paramref name="messages"/>.
    /// </returns>
    public async ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(
        IReadOnlyList<MessageEnvelope<T>> messages,
        DispatchContext context) where T : notnull
    {
        var results = new List<DispatchResult>(messages.Count);
        foreach (var msg in messages)
            results.Add(await PublishAsync(msg, context));
        return results;
    }

    /// <inheritdoc/>
    public ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context)
    {
        if (_shouldFail)
            return new ValueTask<DispatchResult>(DispatchResult.FailAndRetry(_failureException!));

        _rawMessages.Enqueue(new PublishedRawMessage(
            MessageType: message.MessageType,
            Payload: message.Payload,
            Metadata: metadata));

        return new ValueTask<DispatchResult>(DispatchResult.Ok());
    }

    /// <summary>
    /// Provides a fluent assertion to verify that a message matching the specified type alias was published.
    /// </summary>
    /// <param name="messageTypeAlias">The string alias representing the message type.</param>
    /// <returns>An assertion interface to chain further constraints.</returns>
    public IFakeBrokerAssertion ShouldHavePublished(string messageTypeAlias) =>
        new FakeBrokerAssertion(_rawMessages, messageTypeAlias);

    /// <summary>
    /// Clears all captured messages, resetting the state of the fake broker.
    /// </summary>
    public void Reset() => _rawMessages.Clear();
}






