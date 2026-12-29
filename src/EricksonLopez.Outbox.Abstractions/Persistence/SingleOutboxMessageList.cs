// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections;
using System.Collections.Generic;

namespace EricksonLopez.Outbox.Persistence;

/// <summary>
/// Represents a zero-allocation, stack-allocated <see cref="IReadOnlyList{T}"/> wrapper around a single <see cref="OutboxMessage"/>.
/// </summary>
internal readonly struct SingleOutboxMessageList : IReadOnlyList<OutboxMessage>
{
    private readonly OutboxMessage _message;

    /// <summary>
    /// Initializes a new instance of the <see cref="SingleOutboxMessageList"/> struct wrapping the specified message.
    /// </summary>
    /// <param name="message">The single outbox message to wrap.</param>
    public SingleOutboxMessageList(OutboxMessage message)
    {
        _message = message;
    }

    /// <inheritdoc/>
    public int Count => 1;

    /// <inheritdoc/>
    public OutboxMessage this[int index] => index == 0 ? _message : throw new ArgumentOutOfRangeException(nameof(index));

    /// <summary>
    /// Returns a stack-allocated enumerator for the single wrapped message.
    /// </summary>
    /// <returns>A <see cref="Enumerator"/> instance.</returns>
    public Enumerator GetEnumerator() => new(_message);

    IEnumerator<OutboxMessage> IEnumerable<OutboxMessage>.GetEnumerator()
        => new Enumerator(_message);

    IEnumerator IEnumerable.GetEnumerator()
        => new Enumerator(_message);

    /// <summary>
    /// Enumerates a single <see cref="OutboxMessage"/> without heap allocations.
    /// </summary>
    public struct Enumerator : IEnumerator<OutboxMessage>
    {
        private readonly OutboxMessage _message;
        private int _state;

        /// <summary>
        /// Initializes a new instance of the <see cref="Enumerator"/> struct for the specified outbox message.
        /// </summary>
        /// <param name="message">The single outbox message to enumerate.</param>
        public Enumerator(OutboxMessage message)
        {
            _message = message;
            _state = 0;
        }

        /// <inheritdoc/>
        public OutboxMessage Current => _message;
        object IEnumerator.Current => _message;

        /// <inheritdoc/>
        public bool MoveNext()
        {
            if (_state == 0)
            {
                _state = 1;
                return true;
            }

            _state = 2;
            return false;
        }

        /// <inheritdoc/>
        public void Reset() => _state = 0;

        /// <inheritdoc/>
        public void Dispose() { }
    }
}
