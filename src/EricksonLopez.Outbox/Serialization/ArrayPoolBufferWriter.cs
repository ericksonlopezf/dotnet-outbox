// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;

namespace EricksonLopez.Outbox.Serialization;

/// <summary>
/// Provides an <see cref="IBufferWriter{T}"/> implementation that uses <see cref="ArrayPool{T}"/>.
/// Must be disposed to return the rented array to the pool.
/// </summary>
internal sealed class ArrayPoolBufferWriter<T> : IBufferWriter<T>, IDisposable
{
    private T[]? _buffer;
    private int _index;
    private const int DefaultInitialBufferSize = 256;

    public ArrayPoolBufferWriter(int initialCapacity = DefaultInitialBufferSize)
    {
        if (initialCapacity <= 0)
        {
            throw new ArgumentException("Initial capacity must be greater than zero.", nameof(initialCapacity));
        }

        _buffer = ArrayPool<T>.Shared.Rent(initialCapacity);
        _index = 0;
    }

    public ReadOnlyMemory<T> WrittenMemory => GetBufferOrThrow().AsMemory(0, _index);

    public ReadOnlySpan<T> WrittenSpan => GetBufferOrThrow().AsSpan(0, _index);

    public int WrittenCount
    {
        get
        {
            ObjectDisposedException.ThrowIf(_buffer is null, this);
            return _index;
        }
    }

    public int Capacity => GetBufferOrThrow().Length;

    public void Clear()
    {
        ObjectDisposedException.ThrowIf(_buffer is null, this);
        _index = 0;
    }

    public void Advance(int count)
    {
        var buffer = GetBufferOrThrow();
        if (count < 0)
        {
            throw new ArgumentException("Count cannot be negative.", nameof(count));
        }

        if (_index > buffer.Length - count)
        {
            throw new InvalidOperationException("Advanced past capacity.");
        }

        _index += count;
    }

    public Memory<T> GetMemory(int sizeHint = 0)
    {
        var buffer = CheckAndResizeBuffer(sizeHint);
        return buffer.AsMemory(_index);
    }

    public Span<T> GetSpan(int sizeHint = 0)
    {
        var buffer = CheckAndResizeBuffer(sizeHint);
        return buffer.AsSpan(_index);
    }

    private T[] CheckAndResizeBuffer(int sizeHint)
    {
        var buffer = GetBufferOrThrow();
        if (sizeHint < 0)
        {
            throw new ArgumentException("Size hint cannot be negative.", nameof(sizeHint));
        }

        if (sizeHint == 0)
        {
            sizeHint = 1;
        }

        if (sizeHint > buffer.Length - _index)
        {
            int newSize = CalculateNewSize(buffer.Length, sizeHint);

            var newBuffer = ArrayPool<T>.Shared.Rent(newSize);
            buffer.AsSpan(0, _index).CopyTo(newBuffer);
            ReturnArrayToPool(buffer);
            _buffer = buffer = newBuffer;
        }

        return buffer;
    }

    public void Dispose()
    {
        var buffer = _buffer;
        if (buffer != null)
        {
            _buffer = null;
            ReturnArrayToPool(buffer);
        }
    }

    private T[] GetBufferOrThrow()
    {
        var buffer = _buffer;
        ObjectDisposedException.ThrowIf(buffer is null, this);
        return buffer;
    }

    private static void ReturnArrayToPool(T[] array)
    {
        ArrayPool<T>.Shared.Return(array, clearArray: true);
    }

    internal static readonly int MaxDoublingCapacity = Array.MaxLength / 2;

    internal static int CalculateNewSize(int currentLength, int sizeHint)
    {
        int growBy = Math.Max(sizeHint, currentLength);
        if (growBy == currentLength && currentLength > MaxDoublingCapacity)
        {
            growBy = sizeHint;
        }

        if (currentLength > Array.MaxLength - growBy)
        {
            throw new InvalidOperationException("Requested buffer size is too large.");
        }

        return currentLength + growBy;
    }
}

