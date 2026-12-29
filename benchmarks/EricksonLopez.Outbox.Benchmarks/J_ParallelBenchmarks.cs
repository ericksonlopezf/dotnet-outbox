// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace EricksonLopez.Outbox.Benchmarks;

[MemoryDiagnoser]
public class J_ParallelBenchmarks
{
    private sealed class DummyTransactionContext : IOutboxTransactionContext
    {
        public object Connection => null!;
        public object Transaction => this;
        public void Dispose() { }
    }

    private sealed class NullOutboxRepository : IOutboxRepository
    {
        public ValueTask InsertAsync(OutboxMessage message, IOutboxTransactionContext? transaction, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask InsertBatchAsync(IEnumerable<OutboxMessage> messages, IOutboxTransactionContext? transaction, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> messages, IOutboxTransactionContext? transaction, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<IReadOnlyList<OutboxMessage>> GetPendingMessagesAsync(int batchSize, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(Array.Empty<OutboxMessage>());

        public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(Array.Empty<OutboxMessage>());

        public ValueTask MarkAsDispatchedAsync(IEnumerable<Guid> messageIds, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan timeout, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(0);

        public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(0);

        public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken cancellationToken = default)
            => ValueTask.CompletedTask;

        public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
            => ValueTask.FromResult(0L);

        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<OutboxMessage?>(null);

        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<OutboxMessage?>(null);

        public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken cancellationToken = default)
            => ValueTask.FromResult(0);
    }

    private sealed class DummyTypeResolver : EricksonLopez.Outbox.Serialization.IOutboxMessageTypeResolver
    {
        public string GetAlias(System.Type messageType) => messageType.Name;
        public bool TryGetAlias(Type messageType, out string? alias) { alias = messageType.Name; return true; }
        public System.Type Resolve(string alias) => typeof(OrderCreatedEvent);
        public IReadOnlyDictionary<string, System.Type> GetAllMappings() => new Dictionary<string, System.Type>();
    }

    private Microsoft.Extensions.Hosting.IHost _host = null!;
    private IOutbox _outbox = null!;
    private OrderCreatedEvent _testEvent = null!;
    private DummyTransactionContext _transaction = new();

    [Params(1, 4, 16, 64)]
    public int ThreadCount { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _testEvent = new OrderCreatedEvent(Guid.NewGuid(), 100.5m, DateTimeOffset.UtcNow);

        var hostBuilder = Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .ConfigureServices((context, services) =>
            {
                services.AddLogging();
                services.AddSingleton<IOutboxRepository, NullOutboxRepository>();
                services.AddSingleton<EricksonLopez.Outbox.Serialization.IOutboxMessageTypeResolver, DummyTypeResolver>();
                services.AddOutbox();
                services.AddSingleton<EricksonLopez.Outbox.Serialization.IOutboxSerializer, EricksonLopez.Outbox.Serialization.NativeAotJsonSerializer>();
                services.AddSingleton<System.Text.Json.Serialization.JsonSerializerContext>(BenchmarkJsonContext.Default);
            });

        _host = hostBuilder.Build();
        _outbox = _host.Services.GetRequiredService<IOutbox>();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _host?.Dispose();
    }

    [Benchmark]
    public async Task EricksonLopezOutbox_StoreAsync_Parallel()
    {
        var tasks = new Task[ThreadCount];
        for (int i = 0; i < ThreadCount; i++)
        {
            tasks[i] = Task.Run(async () => await _outbox.StoreAsync(_testEvent, _transaction).ConfigureAwait(false));
        }
        await Task.WhenAll(tasks);
    }
}
