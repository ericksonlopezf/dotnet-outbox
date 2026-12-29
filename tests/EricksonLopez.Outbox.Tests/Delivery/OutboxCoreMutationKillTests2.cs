// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Diagnostics;
using EricksonLopez.Outbox.Dispatcher;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MultiTenancy;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Retry;
using EricksonLopez.Outbox.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Delivery;

[Trait("Category", "Unit")]
public sealed class OutboxCoreMutationKillTests2
{
    private sealed record KillItem(string Name);

    private sealed class SimpleTx : IOutboxTransactionContext
    {
        public object Connection { get; } = new();
        public object Transaction { get; } = new();
    }

    private sealed class FakeDbConnectionStub : DbConnection
    {
        private string _cs = string.Empty;
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string ConnectionString { get => _cs; set => _cs = value ?? string.Empty; }
        public override string Database => "db";
        public override string DataSource => "ds";
        public override string ServerVersion => "1.0";
        public override System.Data.ConnectionState State => System.Data.ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() { }
        protected override DbTransaction BeginDbTransaction(System.Data.IsolationLevel isolationLevel) => new FakeDbTransactionStub(this);
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class FakeDbTransactionStub(DbConnection conn) : DbTransaction
    {
        public override System.Data.IsolationLevel IsolationLevel => System.Data.IsolationLevel.ReadCommitted;
        protected override DbConnection DbConnection => conn;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class StubPublisher : IBrokerPublisher
    {
        public string BrokerSystemName => "stub";
        public Func<OutboxMessage, OutboxMessageMetadata, DispatchContext, Task<DispatchResult>>? OnPublish { get; set; }
        public ValueTask<DispatchResult> PublishAsync<T>(MessageEnvelope<T> message, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult(DispatchResult.Ok()) : ValueTask.FromResult(DispatchResult.Ok());
        public ValueTask<IReadOnlyList<DispatchResult>> PublishBatchAsync<T>(IReadOnlyList<MessageEnvelope<T>> messages, DispatchContext context) where T : notnull =>
            BrokerSystemName.Length > 0 ? ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]) : ValueTask.FromResult<IReadOnlyList<DispatchResult>>([]);
        public async ValueTask<DispatchResult> PublishRawAsync(OutboxMessage message, OutboxMessageMetadata metadata, DispatchContext context)
            => OnPublish is not null ? await OnPublish(message, metadata, context).ConfigureAwait(false) : DispatchResult.Ok();
    }

    private sealed class StubRepo : IOutboxRepository
    {
        public Action<OutboxMessage>? OnInsert { get; set; }
        public Action<ReadOnlyMemory<OutboxMessage>>? OnInsertBatch { get; set; }
        public Func<IReadOnlyList<OutboxMessage>, TimeSpan, CancellationToken, ValueTask<int>>? OnRenewAsync { get; set; }
        public Action<IReadOnlyList<OutboxMessage>, TimeSpan, CancellationToken>? OnRenew { get; set; }
        public Action<IReadOnlyList<OutboxMessage>, string, bool, CancellationToken>? OnMarkFailed { get; set; }
        public Action<IReadOnlyList<OutboxMessage>, CancellationToken>? OnMarkDispatched { get; set; }
        public Func<IReadOnlyList<OutboxMessage>, CancellationToken, ValueTask>? OnMarkDispatchedAsync { get; set; }
        public Action<IReadOnlyList<OutboxMessage>, DateTimeOffset?, CancellationToken>? OnRelease { get; set; }
        public Func<int, CancellationToken, ValueTask<IReadOnlyList<OutboxMessage>>>? OnFetch { get; set; }
        public Func<CancellationToken, long>? OnPending { get; set; }
        public Func<DateTimeOffset, int, CancellationToken, ValueTask<int>>? OnPurge { get; set; }

        public ValueTask InsertAsync(OutboxMessage record, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        {
            OnInsert?.Invoke(record);
            return ValueTask.CompletedTask;
        }

        public ValueTask InsertBatchAsync(ReadOnlyMemory<OutboxMessage> records, IOutboxTransactionContext transaction, CancellationToken cancellationToken = default)
        {
            OnInsertBatch?.Invoke(records);
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<OutboxMessage>> FetchPendingAsync(int batchSize, CancellationToken cancellationToken = default)
            => OnFetch is not null ? OnFetch(batchSize, cancellationToken) : ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);

        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, CancellationToken cancellationToken = default) => ValueTask.FromResult<OutboxMessage?>(null);
        public ValueTask<OutboxMessage?> GetMessageAsync(Guid id, DateTimeOffset? createdAtHint, CancellationToken cancellationToken = default) => ValueTask.FromResult<OutboxMessage?>(null);

        public ValueTask MarkAsDispatchedAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken = default)
        {
            if (OnMarkDispatchedAsync is not null)
            {
                return OnMarkDispatchedAsync(messages, cancellationToken);
            }
            OnMarkDispatched?.Invoke(messages, cancellationToken);
            return ValueTask.CompletedTask;
        }

        public ValueTask MarkAsFailedAsync(IReadOnlyList<OutboxMessage> messages, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
        {
            OnMarkFailed?.Invoke(messages, error, isDeadLetter, cancellationToken);
            return ValueTask.CompletedTask;
        }

        public ValueTask MarkAsFailedAsync(OutboxMessage message, string error, bool isDeadLetter = false, CancellationToken cancellationToken = default)
        {
            OnMarkFailed?.Invoke([message], error, isDeadLetter, cancellationToken);
            return ValueTask.CompletedTask;
        }

        public ValueTask<int> ReclaimStaleMessagesAsync(TimeSpan staleTimeout, CancellationToken cancellationToken = default) => ValueTask.FromResult(0);

        public ValueTask ReleaseInFlightAsync(IReadOnlyList<OutboxMessage> messages, DateTimeOffset? deliverAt = null, CancellationToken cancellationToken = default)
        {
            OnRelease?.Invoke(messages, deliverAt, cancellationToken);
            return ValueTask.CompletedTask;
        }

        public ValueTask<int> RenewLeaseAsync(IReadOnlyList<OutboxMessage> messages, TimeSpan leaseExtension, CancellationToken cancellationToken = default)
        {
            if (OnRenewAsync is not null)
            {
                return OnRenewAsync(messages, leaseExtension, cancellationToken);
            }
            OnRenew?.Invoke(messages, leaseExtension, cancellationToken);
            return ValueTask.FromResult(messages.Count);
        }

        public ValueTask<int> PurgeDispatchedMessagesAsync(DateTimeOffset cutoff, int batchSize = 1000, CancellationToken cancellationToken = default)
            => OnPurge is not null ? OnPurge(cutoff, batchSize, cancellationToken) : ValueTask.FromResult(0);

        public ValueTask<long> GetPendingCountAsync(CancellationToken cancellationToken = default)
            => OnPending is not null ? ValueTask.FromResult(OnPending(cancellationToken)) : ValueTask.FromResult(0L);
    }

    private sealed class StubDlqRepo : IDeadLetterRepository
    {
        public Action<DeadLetterMessage, CancellationToken>? OnInsert { get; set; }
        public ValueTask InsertAsync(DeadLetterMessage message, IOutboxTransactionContext? transaction = default, CancellationToken cancellationToken = default)
        {
            OnInsert?.Invoke(message, cancellationToken);
            return ValueTask.CompletedTask;
        }
        public ValueTask<IReadOnlyList<DeadLetterMessage>> GetAsync(int limit = 100, DateTimeOffset? after = null, CancellationToken cancellationToken = default) => ValueTask.FromResult<IReadOnlyList<DeadLetterMessage>>([]);
        public ValueTask DeleteAsync(Guid id, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask PurgeAsync(DateTimeOffset olderThan, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
    }

    private sealed class StubSerializer(Action<object, IBufferWriter<byte>> onSerialize) : IOutboxSerializer
    {
        public ReadOnlyMemory<byte> Serialize<TMessage>(TMessage message) => "{}"u8.ToArray();
        public void Serialize<TMessage>(TMessage message, IBufferWriter<byte> buffer) => onSerialize(message!, buffer);
        public TMessage Deserialize<TMessage>(ReadOnlySpan<byte> data) => default!;
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, string Message, Exception? Exception)> Entries { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Add((logLevel, formatter(state, exception), exception));
    }

    [Fact]
    public void OutboxCloudEventExtensions_ReservedHeadersBoundariesAndRoundTrip_Covered()
    {
        var allHeaders = Encoding.UTF8.GetBytes("""
            {
              "specversion":"1.0",
              "id":"override",
              "source":"override-src",
              "type":"override-type",
              "datacontenttype":"text/plain",
              "dataschema":"override-schema",
              "subject":"override-subj",
              "time":"2026-01-01T00:00:00Z",
              "data":"override-data",
              "data_base64":"AAAA",
              "correlationid":"c1",
              "causationid":"c2",
              "tenantid":"t1",
              "companyid":"co1",
              "ce-source":"hdr-source",
              "x-source":"fallback-source",
              "ce-subject":"hdr-subject",
              "ce-dataschema":"https://schema.hdr",
              "AZ_09-a.z":"UpperAndBounds",
              "ce-dup_key":"first",
              "ce-dupkey":"second",
              "bad@key":"ignored",
              "---":"ignored-empty",
              "exactlytwentycharstr":"included20",
              "twentyonecharactersxx":"excluded21",
              "":"ignored-empty-key"
            }
            """);

        var msg = new OutboxMessage(
            Id: Guid.Parse("11111111-1111-1111-1111-111111111111"),
            MessageType: "Order.Created",
            Payload: "{\"n\":1}"u8.ToArray(),
            CorrelationId: "corr",
            CausationId: "caus",
            Headers: allHeaders,
            CreatedAt: new DateTimeOffset(2026, 12, 16, 10, 0, 0, TimeSpan.FromHours(2)),
            ProcessedAt: null,
            DeliverAt: null,
            Status: OutboxMessageStatus.Pending,
            RetryCount: 0,
            Error: null)
        {
            TenantId = "ten",
            CompanyId = "comp"
        };

        var env = msg.ToCloudEventEnvelope(source: null, dataContentType: null, subject: null, dataSchema: null);
        env.Source.Should().Be("hdr-source");
        env.Subject.Should().Be("hdr-subject");
        env.DataSchema.Should().Be("https://schema.hdr");
        env.DataContentType.Should().Be("application/json");
        env.Data.Should().NotBeNull();
        env.Time.Should().Be(new DateTimeOffset(2026, 12, 16, 8, 0, 0, TimeSpan.Zero));
        env.ExtensionAttributes.Should().NotBeNull();
        env.ExtensionAttributes!.Keys.Should().Contain(["az09az", "dupkey", "exactlytwentycharstr"]);
        env.ExtensionAttributes["dupkey"].GetString().Should().Be("first");
        env.ExtensionAttributes.Should().NotContainKeys(
            "specversion", "id", "source", "type", "datacontenttype", "dataschema", "subject",
            "time", "data", "data_base64", "correlationid", "causationid", "tenantid", "companyid",
            "twentyonecharactersxx", "bad@key");

        // Fallback to x-source when ce-source absent, explicit overrides all, empty headers -> null parsed
        var xSrcMsg = msg with { Headers = Encoding.UTF8.GetBytes("{\"x-source\":\"xs\"}") };
        xSrcMsg.ToCloudEventEnvelope().Source.Should().Be("xs");
        xSrcMsg.ToCloudEventEnvelope(source: "explicit", dataContentType: "", subject: "s", dataSchema: "ds").Source.Should().Be("explicit");

        var emptyHeadersMsg = msg with { Headers = Encoding.UTF8.GetBytes("{}") };
        emptyHeadersMsg.ToCloudEventEnvelope().Source.Should().Be("urn:outbox:order.created");

        // WriteCloudEventJson null guard + valid flush
        Action actNullBuf = () => msg.WriteCloudEventJson(null!);
        actNullBuf.Should().Throw<ArgumentNullException>();

        var bw = new ArrayBufferWriter<byte>();
        msg.WriteCloudEventJson(bw, source: "urn:bw", subject: "bw-subj", dataSchema: "urn:bw:schema");
        bw.WrittenCount.Should().BeGreaterThan(0);
        var decoded = OutboxCloudEventExtensions.DeserializeCloudEventEnvelope(bw.WrittenSpan);
        decoded.Source.Should().Be("urn:bw");

        // Deserialize null JSON literal -> InvalidOperationException
        Action actDeserNull = () => OutboxCloudEventExtensions.DeserializeCloudEventEnvelope("null"u8);
        actDeserNull.Should().Throw<InvalidOperationException>().WithMessage("*null*");

        // ToOutboxMessage null guard + DataBase64 + non-Guid id + Subject + DataSchema + non-string/null/undefined extensions
        Action actToMsgNull = () => ((OutboxCloudEventEnvelope)null!).ToOutboxMessage();
        actToMsgNull.Should().Throw<ArgumentNullException>();

        var rawBinary = new byte[] { 9, 8, 7 };
        var ext = new Dictionary<string, JsonElement>
        {
            ["str"] = JsonSerializer.SerializeToElement("v"),
            ["num"] = JsonSerializer.SerializeToElement(42),
            ["nil"] = JsonDocument.Parse("null").RootElement.Clone(),
            ["undef"] = default
        };
        var customEnv = new OutboxCloudEventEnvelope
        {
            Id = "not-a-guid",
            Source = "urn:custom",
            Type = "evt.bin",
            Time = null,
            Data = null,
            DataBase64 = rawBinary,
            Subject = "subj-val",
            DataSchema = "schema-val",
            ExtensionAttributes = ext
        };
        var reconstructed = customEnv.ToOutboxMessage();
        reconstructed.Payload.ToArray().Should().Equal(rawBinary);
        reconstructed.CreatedAt.Should().BeCloseTo(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(5));
        using var hdrDoc = JsonDocument.Parse(reconstructed.Headers);
        hdrDoc.RootElement.GetProperty("ce-source").GetString().Should().Be("urn:custom");
        hdrDoc.RootElement.GetProperty("ce-subject").GetString().Should().Be("subj-val");
        hdrDoc.RootElement.GetProperty("ce-dataschema").GetString().Should().Be("schema-val");
        hdrDoc.RootElement.GetProperty("originalceid").GetString().Should().Be("not-a-guid");
        hdrDoc.RootElement.GetProperty("str").GetString().Should().Be("v");
        hdrDoc.RootElement.GetProperty("num").GetString().Should().Be("42");
        hdrDoc.RootElement.TryGetProperty("nil", out _).Should().BeFalse();
        hdrDoc.RootElement.TryGetProperty("undef", out _).Should().BeFalse();

        // Empty Data & DataBase64 + null ExtensionAttributes
        var minimalEnv = new OutboxCloudEventEnvelope { Id = Guid.NewGuid().ToString(), Source = "s", Type = "t" };
        minimalEnv.SpecVersion.Should().Be("1.0");
        minimalEnv.DataContentType.Should().BeNull();
        minimalEnv.ToOutboxMessage().Payload.IsEmpty.Should().BeTrue();
    }

    [Fact]
    public void DefaultErrorSanitizer_DepthAggregateAndExactRedactions_Covered()
    {
        var sanitizer = new DefaultErrorSanitizer();

        // Build chain of 18 exceptions (depth 0..17): depth 16 included, depth 17 truncated
        Exception current = new InvalidOperationException("level-17-excluded");
        for (int d = 16; d >= 0; d--)
        {
            current = new InvalidOperationException($"level-{d}", current);
        }

        var deep = sanitizer.Sanitize(current);
        deep.Should().Contain("level-16");
        deep.Should().NotContain("level-17-excluded");

        // AggregateException with non-duplicate nested sanitized inner messages + 0 inner exceptions
        var innerNested = new InvalidOperationException("inner-a", new InvalidOperationException("nested-detail"));
        var agg = new AggregateException("agg-prefix", innerNested, new InvalidOperationException("inner-b"));
        sanitizer.Sanitize(agg).Should().Contain("agg-prefix").And.Contain(" ---> inner-a ---> nested-detail");

        var aggWithOuterDup = new AggregateException(
            "outer contains (inner-dup)",
            new InvalidOperationException("inner-dup"),
            new InvalidOperationException("inner-unique"));
        sanitizer.Sanitize(aggWithOuterDup).Should().Contain("outer contains");

        // AggregateException with 0 inner exceptions + empty outer + non-empty inner via regular exception
        var emptyAgg = new AggregateException("agg-msg", Array.Empty<Exception>());
        sanitizer.Sanitize(emptyAgg).Should().Be("agg-msg");

        var emptyOuter = new InvalidOperationException(string.Empty, new InvalidOperationException("only-inner"));
        sanitizer.Sanitize(emptyOuter).Should().Be("only-inner");

        var nonEmptyOuter = new InvalidOperationException("outer", new InvalidOperationException("inner"));
        sanitizer.Sanitize(nonEmptyOuter).Should().Be("outer ---> inner");

        // Exact redaction outputs for each regex
        sanitizer.Sanitize("https://x?sig=abc123&sv=1").Should().Be("https://x?sig=***REDACTED***&sv=1");
        sanitizer.Sanitize("Server=s;Password=p1;User=u").Should().Be("Server=s;Password=***REDACTED***;User=u");
        sanitizer.Sanitize("Bearer secret.jwt.tok").Should().Be("Bearer ***REDACTED***");
        sanitizer.Sanitize("Authorization: Basic dXNlcjpwYXNz").Should().Be("Basic ***REDACTED***");
        sanitizer.Sanitize("amqp://user:secret@broker:5672").Should().Be("amqp://user:***REDACTED***@broker:5672");
        sanitizer.Sanitize("""{"apiKey":"topsecret"}""").Should().Be("""{"apiKey":"***REDACTED***"}""");
    }

    [Fact]
    public async Task DefaultOutbox_MaxAgeBoundaryTraceStateReentrancyAndHeaderPool_Covered()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero));
        var inserted = new List<OutboxMessage>();
        var batches = new List<OutboxMessage[]>();
        var repo = new StubRepo
        {
            OnInsert = m => inserted.Add(m),
            OnInsertBatch = b => batches.Add(b.ToArray())
        };
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(typeof(KillItem), out Arg.Any<string?>()).Returns(ci =>
        {
            ci[1] = "kill.item";
            return true;
        });

        var recordedTags = new List<string?>();
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (inst, l) =>
        {
            if (inst.Name == "messaging.outbox.store.duration") l.EnableMeasurementEvents(inst);
        };
        meterListener.SetMeasurementEventCallback<double>((inst, m, tags, s) =>
        {
            foreach (var kv in tags)
            {
                if (kv.Key == "message_type") recordedTags.Add(kv.Value?.ToString());
            }
        });
        meterListener.Start();

        var runtimeOpts = new OutboxRuntimeOptions
        {
            MaxMessageAge = TimeSpan.FromHours(2),
            IncludeMessageTypeTag = true,
            MaxHeaderSizeInBytes = 200_000
        };

        DefaultOutbox? outbox = null;
        int serializeDepth = 0;
        var serializer = new StubSerializer((msg, buf) =>
        {
            serializeDepth++;
            var item = (KillItem)msg;
            var json = Encoding.UTF8.GetBytes($"{{\"n\":\"{item.Name}\"}}");
            var span = buf.GetSpan(json.Length);
            json.CopyTo(span);
            buf.Advance(json.Length);
            if (serializeDepth == 1 && outbox is not null)
            {
                // Reentrant call while outer is serializing
                outbox.StoreAsync(new KillItem("nested"), new SimpleTx()).AsTask().GetAwaiter().GetResult();
            }
            serializeDepth--;
        });

        outbox = new DefaultOutbox(repo, serializer, resolver, Options.Create(runtimeOpts), new OutboxMetrics(), clock);

        // MaxMessageAge == 2h -> grace = 2h/10 = 12min -> deadline = 1h48m
        var okDeliverAt = clock.GetUtcNow().AddHours(1).AddMinutes(47);
        var badDeliverAt = clock.GetUtcNow().AddHours(1).AddMinutes(48);
        await outbox.StoreAsync(new KillItem("ok"), new SimpleTx(), new OutboxMessageMetadata(), okDeliverAt);
        Func<Task> actAtDeadline = async () => await outbox.StoreAsync(new KillItem("bad"), new SimpleTx(), new OutboxMessageMetadata(), badDeliverAt);
        await actAtDeadline.Should().ThrowAsync<ArgumentOutOfRangeException>().WithMessage("*MaxMessageAge*");

        // Reentrancy verified (nested + outer both stored)
        inserted.Should().HaveCount(2);

        // Batch store records "batch" message_type tag
        await outbox.StoreAsync(new ReadOnlyMemory<KillItem>([new KillItem("b1"), new KillItem("b2")]), new SimpleTx());
        batches.Should().HaveCount(1);
        recordedTags.Should().Contain("batch");

        // Activity TraceParent & TraceState + large headers (>65536 buffer capacity recycle)
        using var src = new ActivitySource("kill.test.src");
        using var actListener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData
        };
        ActivitySource.AddActivityListener(actListener);
        using var activity = src.StartActivity("op");
        activity!.TraceStateString = "rojo=00f067aa0ba902b7";

        var bigMeta = new OutboxMessageMetadata(
            correlationId: null,
            causationId: null,
            messageType: null,
            entries: new MetadataEntry[] { new MetadataEntry("big", new string('a', 70_000)) });
        await outbox.StoreAsync(new KillItem("big-hdr"), new SimpleTx(), bigMeta, deliverAt: null);
        var bigStored = inserted.Last();
        var hdrStr = Encoding.UTF8.GetString(bigStored.Headers.Span);
        hdrStr.Should().Contain("traceparent").And.Contain("tracestate").And.Contain("rojo=00f067aa0ba902b7");

        // Header precedence: x-company-id, company-id, companyid, app.current_company_id & x-tenant-id, tenant-id
        var metaCompanyId1 = new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new MetadataEntry("company-id", "c-cid"), new MetadataEntry("tenant-id", "t-tid") });
        await outbox.StoreAsync(new KillItem("prec1"), new SimpleTx(), metaCompanyId1, null);
        inserted.Last().CompanyId.Should().Be("c-cid");
        inserted.Last().TenantId.Should().Be("t-tid");

        var metaCompanyId2 = new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new MetadataEntry("companyid", "c-id2") });
        await outbox.StoreAsync(new KillItem("prec2"), new SimpleTx(), metaCompanyId2, null);
        inserted.Last().CompanyId.Should().Be("c-id2");
        inserted.Last().TenantId.Should().Be("c-id2");

        var metaCompanyId3 = new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new MetadataEntry("app.current_company_id", "c-app") });
        await outbox.StoreAsync(new KillItem("prec3"), new SimpleTx(), metaCompanyId3, null);
        inserted.Last().CompanyId.Should().Be("c-app");

        // Explicit metadata.TenantId/CompanyId without headers emits x-tenant-id / x-company-id
        var explicitMeta = new OutboxMessageMetadata(null, null, null, tenantId: "exp-t", companyId: "exp-c");
        await outbox.StoreAsync(new KillItem("exp"), new SimpleTx(), explicitMeta, null);
        Encoding.UTF8.GetString(inserted.Last().Headers.Span).Should().Contain("\"x-tenant-id\":\"exp-t\"").And.Contain("\"x-company-id\":\"exp-c\"");

        // Too-large header exception resets thread-static writer cleanly so subsequent write works
        runtimeOpts.MaxHeaderSizeInBytes = 10;
        Func<Task> actTooLarge = async () => await outbox.StoreAsync(new KillItem("too-big"), new SimpleTx(), explicitMeta, null);
        await actTooLarge.Should().ThrowAsync<OutboxHeadersTooLargeException>();
        runtimeOpts.MaxHeaderSizeInBytes = 10_000;
        await outbox.StoreAsync(new KillItem("recovered"), new SimpleTx(), explicitMeta, null);
        inserted.Last().MessageType.Should().Be("kill.item");
    }

    [Fact]
    public async Task OutboxChannel_LeaseRenewalBrokerSelectorHeadersAndDlqFallback_Covered()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 12, 16, 12, 0, 0, TimeSpan.Zero));
        var renewCalls = new List<(int Count, TimeSpan Extension)>();
        var released = new List<DateTimeOffset?>();
        var failed = new List<(string Error, bool IsDlq)>();
        var markFailedTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var markFailedCount = 0;
        var repo = new StubRepo
        {
            OnRenew = (msgs, ext, _) =>
            {
                renewCalls.Add((msgs.Count, ext));
                if (renewCalls.Count == 1)
                {
                    throw new InvalidOperationException("transient renew failure");
                }
            },
            OnRelease = (_, deliverAt, _) => released.Add(deliverAt),
            OnMarkFailed = (_, err, dlq, _) =>
            {
                failed.Add((err, dlq));
                if (Interlocked.Increment(ref markFailedCount) >= 2)
                {
                    markFailedTcs.TrySetResult(true);
                }
            }
        };
        var dlqRepo = new StubDlqRepo
        {
            OnInsert = (_, _) => throw new InvalidOperationException("dlq insert fail")
        };

        var logger = new RecordingLogger<OutboxChannel>();
        var defaultPub = new StubPublisher();
        var routedPub = new StubPublisher();
        var services = new ServiceCollection();
        services.AddSingleton<IOutboxRepository>(repo);
        services.AddSingleton<IDeadLetterRepository>(dlqRepo);
        var sp = services.BuildServiceProvider();

        var selector = new DefaultBrokerSelector(null, new Dictionary<string, IBrokerPublisher>
        {
            ["routed.msg"] = routedPub
        });

        var releaseLatch = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        routedPub.OnPublish = async (m, meta, ctx) =>
        {
            await releaseLatch.Task;
            return DispatchResult.FailAndRetry(new InvalidOperationException("delayed no retry"), incrementRetryCount: false);
        };

        var channel = new OutboxChannel(
            logger,
            defaultPub,
            Options.Create(new OutboxDispatcherOptions
            {
                EnableAutoLeaseRenewal = true,
                LeaseRenewalInterval = null,
                ReclaimTimeout = TimeSpan.FromMilliseconds(300),
                MaxRetryCount = 5,
                DbRetryMaxAttempts = 0,
                BatchSize = 10
            }),
            Options.Create(new OutboxRuntimeOptions { IncludeMessageTypeTag = true }),
            new OutboxMetrics(),
            sp.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            clock,
            brokerSelector: selector,
            dispatchContextAccessor: null,
            tenantBrokerRouter: null);

        using var cts = new CancellationTokenSource();
        var runTask = channel.ProcessMessagesAsync(cts.Token);

        var routedMsg = new OutboxMessage(
            Guid.NewGuid(), "routed.msg", Encoding.UTF8.GetBytes("{\"Password\":\"secret123\"}"),
            null, null, ReadOnlyMemory<byte>.Empty, clock.GetUtcNow(), null, null, OutboxMessageStatus.InFlight, 0, null);
        await channel.WriteAsync(routedMsg, cts.Token);
        await Task.Delay(30);

        // Advance past 100ms (ReclaimTimeout 300ms / 3 = 100ms; NOT 50ms and NOT 900ms)
        clock.Advance(TimeSpan.FromMilliseconds(60));
        await Task.Delay(20);
        renewCalls.Should().BeEmpty();

        clock.Advance(TimeSpan.FromMilliseconds(50));
        await Task.Delay(30);
        renewCalls.Should().HaveCount(1);
        logger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Background lease renewal failed"));

        // Second timer tick works because renewalBusy reset in finally
        clock.Advance(TimeSpan.FromMilliseconds(100));
        await Task.Delay(30);
        renewCalls.Should().HaveCount(2);

        releaseLatch.SetResult(true);
        await Task.Delay(40);
        released.Should().ContainSingle(d => d == clock.GetUtcNow().AddSeconds(5));

        // Selector throwing marks fatal & falls back when DLQ throws, sanitizing payload
        var unknownMsg = new OutboxMessage(
            Guid.NewGuid(), "unknown.msg", Encoding.UTF8.GetBytes("{\"password\":\"topsecret\"}"),
            null, null, Encoding.UTF8.GetBytes("{\"app.current_company_id\":\"co-1\",\"tenant-id\":\"t-1\"}"),
            clock.GetUtcNow(), null, null, OutboxMessageStatus.InFlight, 0, null);
        await channel.WriteAsync(unknownMsg, cts.Token);
        // Bad headers & selector throwing both reach MarkAsFailedAsync
        var badHeadersMsg = new OutboxMessage(
            Guid.NewGuid(), "routed.msg", Encoding.UTF8.GetBytes("{}"),
            null, null, Encoding.UTF8.GetBytes("{invalid-json"),
            clock.GetUtcNow(), null, null, OutboxMessageStatus.InFlight, 0, null);
        await channel.WriteAsync(badHeadersMsg, cts.Token);
        await markFailedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        failed.Should().Contain(f => f.IsDlq);
        failed.Should().Contain(f => f.Error.Contains("Failed to deserialize headers") && f.IsDlq);
        logger.Entries.Should().Contain(e => e.Message.Contains("***REDACTED***") || e.Message.Contains("Fallback"));

        // ParseHeadersFast non-object / boolean / nested skip coverage
        var parsed = new Dictionary<string, string>();
        OutboxChannel.ParseHeadersFast("[1,2]"u8, parsed);
        parsed.Should().BeEmpty();
        OutboxChannel.ParseHeadersFast("{\"b1\":true,\"b2\":false,\"n\":123,\"nil\":null,\"obj\":{\"a\":1},\"arr\":[1]}"u8, parsed);
        parsed["b1"].Should().Be("true");
        parsed["b2"].Should().Be("false");
        parsed["n"].Should().Be("123");
        parsed.Should().NotContainKeys("nil", "obj", "arr");

        channel.Complete();
        await cts.CancelAsync();
        await runTask;
    }

    [Fact]
    public async Task SupportClasses_OptionsCleanupHealthRetrySerializerAndAccessors_Covered()
    {
        // 1. OutboxDispatcherOptionsValidator LeaseRenewalInterval <= 0
        var validator = new OutboxDispatcherOptionsValidator();
        validator.Validate(null, new OutboxDispatcherOptions { LeaseRenewalInterval = TimeSpan.Zero }).Failed.Should().BeTrue();
        validator.Validate(null, new OutboxDispatcherOptions { LeaseRenewalInterval = TimeSpan.FromSeconds(1) }).Succeeded.Should().BeTrue();

        // 2. DispatchContext null guards & whitespace router result fallback
        var router = Substitute.For<ITenantBrokerRouter>();
        router.ResolveDestination("t", "base", "type").Returns("   ");
        var ctx = new DispatchContext(CancellationToken.None, 1, router);
        ctx.ResolveDestination("t", "base", "type").Should().Be("base");
        Action actNullBase = () => ctx.ResolveDestination("t", null!, "type");
        Action actNullType = () => ctx.ResolveDestination("t", "base", null!);
        actNullBase.Should().Throw<ArgumentNullException>();
        actNullType.Should().Throw<ArgumentNullException>();

        // 3. DefaultOutboxJsonSerializer non-string buffer serialization
        var defaultSer = new DefaultOutboxJsonSerializer();
        var bw = new ArrayBufferWriter<byte>();
        defaultSer.Serialize(new KillItem("abc"), bw);
        Encoding.UTF8.GetString(bw.WrittenSpan).Should().Contain("\"Name\":\"abc\"");
        defaultSer.Deserialize<KillItem>(bw.WrittenSpan).Name.Should().Be("abc");

        // 4. OutboxOptions & OutboxServiceCollectionExtensions + SelectorBrokerPublisher
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IOutboxRepository>(new StubRepo());
        services.AddSingleton<IOutboxSerializer>(defaultSer);
        services.AddSingleton<IOutboxMessageTypeResolver>(Substitute.For<IOutboxMessageTypeResolver>());
        var defaultPub = new StubPublisher();
        var repo = new StubRepo();
        services.AddOutbox(o => o
            .UseBroker(_ => new StubPublisher(), new ExponentialBackoffRetryPolicy(TimeSpan.FromMilliseconds(1), 1, 2.0, TimeSpan.FromMilliseconds(2)))
            .RouteGroup((IEnumerable<string>)["a.evt", "b.evt"]).ToPublisher(new StubPublisher())
            .UseTenantBrokerRouter(router));

        using var sp = services.BuildServiceProvider();
        sp.GetRequiredService<IBrokerPublisher>().Should().BeOfType<RetryDispatcherInterceptor>();
        sp.GetRequiredService<IBrokerSelector>().GetPublisher(new OutboxMessage(Guid.NewGuid(), "a.evt", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null))
            .Should().NotBeNull();

        // Pre-registered IBrokerPublisher + Routes only -> SelectorBrokerPublisher
        var servicesPre = new ServiceCollection();
        var prePub = new StubPublisher();
        servicesPre.AddSingleton<IBrokerPublisher>(prePub);
        servicesPre.AddOutbox(o => o.Route("r.evt").ToPublisher(prePub));
        using var spPre = servicesPre.BuildServiceProvider();
        spPre.GetRequiredService<IBrokerSelector>().GetPublisher(new OutboxMessage(Guid.NewGuid(), "other", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null))
            .Should().BeSameAs(prePub);

        var servicesRoutesOnly = new ServiceCollection();
        servicesRoutesOnly.AddOutbox(o => o.Route("r.evt").ToPublisher(prePub));
        using var spRoutesOnly = servicesRoutesOnly.BuildServiceProvider();
        var selPub = spRoutesOnly.GetRequiredService<IBrokerPublisher>();
        (await selPub.PublishRawAsync(new OutboxMessage(Guid.NewGuid(), "r.evt", ReadOnlyMemory<byte>.Empty, null, null, ReadOnlyMemory<byte>.Empty, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), new OutboxMessageMetadata(), ctx)).Success.Should().BeTrue();
        Action actSelNull = () => _ = new SelectorBrokerPublisher(null!);
        actSelNull.Should().Throw<ArgumentNullException>();

        // 5. AmbientOutboxDispatchContextAccessor & AmbientOutboxTransactionContextAccessor
        var dispatchAcc = new AmbientOutboxDispatchContextAccessor();
        using (var outerD = dispatchAcc.BeginScope(new OutboxDispatchTenantContext("t1", "c1", "TENANT")))
        {
            var innerD = dispatchAcc.BeginScope(new OutboxDispatchTenantContext("t2", "c2", "TENANT"));
            outerD.Dispose(); // out-of-order dispose -> inner still active, parent skip test when inner disposes
            dispatchAcc.Current!.Value.TenantId.Should().Be("t2");
            innerD.Dispose();
            dispatchAcc.Current.Should().BeNull();
        }

        var txAcc = new AmbientOutboxTransactionContextAccessor();
        Action actTxNull = () => txAcc.BeginScope(null!);
        Action actConnNull = () => txAcc.BeginScope(null!, new FakeDbTransactionStub(new FakeDbConnectionStub()));
        Action actDbTxNull = () => txAcc.BeginScope(new FakeDbConnectionStub(), null!);
        actTxNull.Should().Throw<ArgumentNullException>();
        actConnNull.Should().Throw<ArgumentNullException>();
        actDbTxNull.Should().Throw<ArgumentNullException>();

        using var dbConn = new FakeDbConnectionStub();
        using var dbTx = new FakeDbTransactionStub(dbConn);
        using (var outerT = txAcc.BeginScope(dbConn, dbTx))
        {
            var innerT = txAcc.BeginScope(new SimpleTx());
            outerT.Dispose();
            txAcc.Current.Should().NotBeNull();
            innerT.Dispose();
            txAcc.Current.Should().BeNull();
        }

        // 6. ScopedOutboxCollector
        var collectorRepo = new StubRepo { OnInsertBatch = _ => { } };
        var collectorResolver = Substitute.For<IOutboxMessageTypeResolver>();
        collectorResolver.TryGetAlias(typeof(KillItem), out Arg.Any<string?>()).Returns(ci =>
        {
            ci[1] = "kill.item";
            return true;
        });
        var collector = new ScopedOutboxCollector(
            collectorRepo, defaultSer, collectorResolver,
            Options.Create(new OutboxRuntimeOptions { IncludeMessageTypeTag = true }), new OutboxMetrics());
        Action actEnqNull = () => collector.Enqueue<KillItem>(null!);
        actEnqNull.Should().Throw<ArgumentNullException>();
        Func<Task> actFlushNullTx = async () => await collector.FlushBeforeCommitAsync((IOutboxTransactionContext)null!);
        await actFlushNullTx.Should().ThrowAsync<ArgumentNullException>();
        Func<Task> actFlushNullConn = async () => await collector.FlushBeforeCommitAsync(null!, dbTx);
        await actFlushNullConn.Should().ThrowAsync<ArgumentNullException>();
        Func<Task> actFlushNullDbTx = async () => await collector.FlushBeforeCommitAsync(dbConn, null!);
        await actFlushNullDbTx.Should().ThrowAsync<ArgumentNullException>();
        (await collector.FlushBeforeCommitAsync(dbConn, dbTx)).Should().Be(0);
        collector.Enqueue(new KillItem("staged"));
        (await collector.FlushBeforeCommitAsync(dbConn, dbTx)).Should().Be(1);

        // 7. OutboxCleanupService: 10 batches max drain + partial stop
        int purgeCalls = 0;
        var cleanRepo = new StubRepo
        {
            OnPurge = (_, batchSize, _) =>
            {
                purgeCalls++;
                return ValueTask.FromResult(purgeCalls <= 11 ? batchSize : 0);
            }
        };
        var cleanClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cleanSvc = new OutboxCleanupService(
            new ServiceCollection().AddSingleton<IOutboxRepository>(cleanRepo).BuildServiceProvider(),
            Options.Create(new OutboxCleanupOptions { Enabled = true, CleanupInterval = TimeSpan.FromSeconds(1), BatchSize = 5 }),
            NullLogger<OutboxCleanupService>.Instance,
            cleanClock);
        using var cleanCts = new CancellationTokenSource();
        var cleanTask = cleanSvc.StartAsync(cleanCts.Token);
        await Task.Delay(30);
        cleanClock.Advance(TimeSpan.FromSeconds(1));
        for (int b = 0; b < 12; b++)
        {
            await Task.Delay(15);
            cleanClock.Advance(TimeSpan.FromMilliseconds(50));
        }
        await cleanCts.CancelAsync();
        await cleanSvc.StopAsync(CancellationToken.None);
        purgeCalls.Should().Be(10); // Capped at MaxDrainBatchesPerCycle == 10

        // 8. CircuitBreakerState: HalfOpen -> RecordFailure -> Open, Open -> RecordFailure stays Open, HalfOpen probe lock, RecordSuccess resets
        var cbClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cb = new CircuitBreakerState(1, TimeSpan.FromSeconds(5), cbClock);
        cb.RecordFailure();
        cb.State.Should().Be(CircuitState.Open);
        cb.RecordFailure(); // while Open -> no-op
        cb.State.Should().Be(CircuitState.Open);
        cbClock.Advance(TimeSpan.FromSeconds(6));
        cb.AllowRequest().Should().BeTrue(); // transitions Open -> HalfOpen, acquires probe
        cb.AllowRequest().Should().BeFalse(); // probe already in flight
        cb.RecordFailure(); // HalfOpen failure -> re-opens & releases probe
        cb.State.Should().Be(CircuitState.Open);
        cbClock.Advance(TimeSpan.FromSeconds(6));
        cb.AllowRequest().Should().BeTrue();
        cb.RecordSuccess();
        cb.State.Should().Be(CircuitState.Closed);

        // 9. Retry policies overflow / NaN / Infinity guards
        var exp = new ExponentialBackoffPolicy(maxAttempts: 1000, initialDelayMs: 86_400_000);
        exp.GetNextDelay(100).Should().Be(TimeSpan.FromHours(24));
        var expRetry = new ExponentialBackoffRetryPolicy(TimeSpan.FromDays(1), 1000, 2.0, TimeSpan.FromSeconds(10));
        expRetry.GetNextDelay(100).Should().Be(TimeSpan.FromSeconds(10));
        var jitter = new JitterRetryPolicy(TimeSpan.FromDays(1), 1000, 2.0, TimeSpan.FromSeconds(10));
        jitter.GetNextDelay(100)!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(12.5));

        // 10. OutboxHealthCheck resolving IHostedService
        var hsServices = new ServiceCollection();
        var hsClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var fakeChannel = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            defaultPub,
            Options.Create(new OutboxDispatcherOptions()),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            new ServiceCollection().BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            hsClock);
        var poller = new AdaptivePoller(
            new ServiceCollection().AddSingleton<IOutboxRepository>(repo).BuildServiceProvider(),
            fakeChannel,
            Options.Create(new OutboxDispatcherOptions()),
            NullLogger<AdaptivePoller>.Instance,
            new OutboxMetrics(),
            hsClock);
        var bgSvc = new OutboxDispatcherBackgroundService(
            NullLogger<OutboxDispatcherBackgroundService>.Instance,
            poller,
            fakeChannel,
            Options.Create(new OutboxDispatcherOptions()),
            hsClock);
        hsServices.AddSingleton<IHostedService>(bgSvc);
        using var hsSp = hsServices.BuildServiceProvider();
        var hc = new OutboxHealthCheck(hsSp, new StubRepo { OnPending = _ => throw new InvalidOperationException("password=abc") }, Options.Create(new OutboxHealthCheckOptions()));
        var hcRes = await hc.CheckHealthAsync(new HealthCheckContext());
        hcRes.Status.Should().Be(HealthStatus.Unhealthy);
        hcRes.Data["dispatcher_state"].Should().Be("stopped");
    }

    [Fact]
    public async Task OutboxCore_RemainingEdgeBranchesAndContracts_KillMutantsToOver95()
    {
        // 1. OutboxOptions: TryAddSingleton skips if IBrokerPublisher already registered, null guards
        var scPre = new ServiceCollection();
        var preBroker = new StubPublisher();
        scPre.AddSingleton<IBrokerPublisher>(preBroker);
        scPre.AddOutbox(o => o.UseBroker<StubPublisher>());
        using var spPre = scPre.BuildServiceProvider();
        spPre.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(preBroker);

        var scPre2 = new ServiceCollection();
        scPre2.AddSingleton<IBrokerPublisher>(preBroker);
        scPre2.AddOutbox(o => o.UseBroker(_ => new StubPublisher()));
        using var spPre2 = scPre2.BuildServiceProvider();
        spPre2.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(preBroker);

        var scPre3 = new ServiceCollection();
        scPre3.AddSingleton<IBrokerPublisher>(preBroker);
        scPre3.AddOutbox(o => o.UseBroker(new StubPublisher()));
        using var spPre3 = scPre3.BuildServiceProvider();
        spPre3.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(preBroker);

        var scPre4 = new ServiceCollection();
        scPre4.AddOutbox(o =>
        {
            Action nullRouter = () => o.UseTenantBrokerRouter((ITenantBrokerRouter)null!);
            nullRouter.Should().Throw<ArgumentNullException>();
        });

        // DefaultBrokerSelector HasRoutes false vs true & ManualOutboxDispatcher default routing
        var emptySelector = new DefaultBrokerSelector(null, new Dictionary<string, IBrokerPublisher>());
        emptySelector.HasRoutes.Should().BeFalse();
        var routeBroker = new StubPublisher();
        var routedSelector = new DefaultBrokerSelector(null, new Dictionary<string, IBrokerPublisher> { ["order.v1"] = routeBroker });
        routedSelector.HasRoutes.Should().BeTrue();
        routedSelector.TryGetRoutedPublisher(new OutboxMessage(Guid.NewGuid(), "order.v1", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), out var routedOut).Should().BeTrue();
        routedOut.Should().BeSameAs(routeBroker);

        // OutboxDispatcherOptionsValidator LeaseRenewalInterval message
        var val = new OutboxDispatcherOptionsValidator();
        val.Validate(null, new OutboxDispatcherOptions { LeaseRenewalInterval = TimeSpan.Zero }).FailureMessage.Should().Contain("LeaseRenewalInterval");

        // OutboxMessageBuilder guards + WithCompanyId
        var emptyTxAcc = new AmbientOutboxTransactionContextAccessor();
        var resolverStub = Substitute.For<IOutboxMessageTypeResolver>();
        resolverStub.TryGetAlias(typeof(KillItem), out Arg.Any<string?>()).Returns(call => { call[1] = "kill.item"; return true; });
        var dummyOutbox = new DefaultOutbox(new StubRepo(), new DefaultOutboxJsonSerializer(), resolverStub, Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics());
        Action noAmbient = () => _ = new OutboxMessageBuilder<KillItem>(dummyOutbox, new KillItem("x")).WithAmbientTransaction(emptyTxAcc);
        noAmbient.Should().Throw<InvalidOperationException>().WithMessage("*ambient outbox transaction context*");
        Action nullComp = () => _ = new OutboxMessageBuilder<KillItem>(dummyOutbox, new KillItem("x")).WithCompanyId(null!);
        nullComp.Should().Throw<ArgumentNullException>();
        var bMsg = new OutboxMessage(Guid.NewGuid(), "kill.item", "{}"u8.ToArray(), null, null, "{\"x-company-id\":\"comp-9\"}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        await new OutboxMessageBuilder<KillItem>(dummyOutbox, new KillItem("x")).WithCompanyId("comp-9").WithTransaction(new SimpleTx()).StoreAsync();

        // DefaultOutboxJsonSerializer parameterless/null options ctor
        var defSer = new DefaultOutboxJsonSerializer(null);
        defSer.Serialize("raw").ToArray().Should().Equal("raw"u8.ToArray());

        // OutboxCloudEventEnvelope unsupported specversion
        Action badSpec = () => _ = JsonSerializer.Deserialize<OutboxCloudEventEnvelope>("{\"specversion\":\"2.0\",\"id\":\"1\",\"source\":\"s\",\"type\":\"t\"}");
        badSpec.Should().Throw<JsonException>().WithMessage("*Unsupported CloudEvents specversion*");

        // 2. Ambient accessors: out-of-order dispose, double dispose, null guards
        var dispAcc = new AmbientOutboxDispatchContextAccessor();
        var s1 = dispAcc.BeginScope(new OutboxDispatchTenantContext("t1", "c1", "TENANT"));
        var s2 = dispAcc.BeginScope(new OutboxDispatchTenantContext("t2", "c2", "TENANT"));
        s1.Dispose();
        s1.Dispose();
        dispAcc.Current!.Value.TenantId.Should().Be("t2");
        s2.Dispose();
        dispAcc.Current.Should().BeNull();

        var txAcc = new AmbientOutboxTransactionContextAccessor();
        var cStub = new FakeDbConnectionStub();
        var tStub = cStub.BeginTransaction();
        Action txNullConn = () => txAcc.BeginScope(null!, tStub);
        txNullConn.Should().Throw<ArgumentNullException>();
        Action txNullTx = () => txAcc.BeginScope(cStub, null!);
        txNullTx.Should().Throw<ArgumentNullException>();
        var ts1 = txAcc.BeginScope(new SimpleTx());
        var ts2 = txAcc.BeginScope(new SimpleTx());
        ts1.Dispose();
        ts1.Dispose();
        ts2.Dispose();
        txAcc.Current.Should().BeNull();

        var collector = new ScopedOutboxCollector(new StubRepo(), defSer, resolverStub, Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics());
        Func<Task> colNullConn = async () => await collector.FlushBeforeCommitAsync(null!, tStub);
        await colNullConn.Should().ThrowAsync<ArgumentNullException>();
        Func<Task> colNullTx = async () => await collector.FlushBeforeCommitAsync(cStub, null!);
        await colNullTx.Should().ThrowAsync<ArgumentNullException>();

        // 3. CircuitBreakerState: HalfOpen via State property -> AllowRequest acquires & locks probe -> RecordFailure resets probe flag -> RecordSuccess closes
        var cbClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cb = new CircuitBreakerState(1, TimeSpan.FromSeconds(5), cbClock);
        Action badDur = () => _ = new CircuitBreakerState(1, TimeSpan.Zero, cbClock);
        badDur.Should().Throw<ArgumentOutOfRangeException>().WithMessage("*Must be > TimeSpan.Zero*");
        cb.RecordFailure();
        cbClock.Advance(TimeSpan.FromSeconds(6));
        cb.State.Should().Be(CircuitState.HalfOpen);
        cb.AllowRequest().Should().BeTrue();
        cb.AllowRequest().Should().BeFalse();
        cb.RecordFailure();
        cbClock.Advance(TimeSpan.FromSeconds(6));
        cb.State.Should().Be(CircuitState.HalfOpen);
        cb.AllowRequest().Should().BeTrue();
        cb.RecordSuccess();
        cb.State.Should().Be(CircuitState.Closed);

        // Retry policies NaN + exact maxMs boundary
        new ExponentialBackoffPolicy(5, 100).GetNextDelay(-5).Should().Be(TimeSpan.FromMilliseconds(100));
        new ExponentialBackoffRetryPolicy(TimeSpan.FromMilliseconds(100), 5, double.NaN, TimeSpan.FromSeconds(5)).GetNextDelay(2).Should().Be(TimeSpan.FromSeconds(5));
        new JitterRetryPolicy(TimeSpan.FromMilliseconds(100), 5, double.NaN, TimeSpan.FromSeconds(5)).GetNextDelay(2)!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(6.25));

        // RetryDispatcherInterceptor: TimeProvider vs null TimeProvider
        var retryClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int retryAttempt = 0;
        var retryInner = new StubPublisher
        {
            OnPublish = (_, _, _) => Task.FromResult(++retryAttempt == 1 ? DispatchResult.FailAndRetry(new InvalidOperationException("tmp")) : DispatchResult.Ok())
        };
        var interceptorWithClock = new RetryDispatcherInterceptor(
            retryInner,
            new ExponentialBackoffRetryPolicy(TimeSpan.FromSeconds(5), 2, 2.0, TimeSpan.FromSeconds(10)),
            new CircuitBreakerState(5),
            NullLogger<RetryDispatcherInterceptor>.Instance,
            retryClock);
        var pubTask = interceptorWithClock.PublishRawAsync(bMsg, new OutboxMessageMetadata(), new DispatchContext(CancellationToken.None, 0)).AsTask();
        await Task.Delay(25);
        pubTask.IsCompleted.Should().BeFalse();
        retryClock.Advance(TimeSpan.FromSeconds(6));
        (await pubTask).Success.Should().BeTrue();

        // 4. OutboxCleanupService: BatchSize=0 clamped to 1, purged < target breaks after 1, delay verified with FakeTimeProvider
        var cleanRepo = new StubRepo();
        var cleanClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int cleanBatchSeen = -1;
        int cleanCalls = 0;
        var firstPurgeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondPurgeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cleanRepo.OnPurge = (_, batchSz, _) =>
        {
            cleanBatchSeen = batchSz;
            int call = Interlocked.Increment(ref cleanCalls);
            if (call == 1)
            {
                firstPurgeTcs.TrySetResult();
            }
            else if (call >= 2)
            {
                secondPurgeTcs.TrySetResult();
            }
            return ValueTask.FromResult(Math.Max(1, batchSz));
        };
        using var cleanSvc = new OutboxCleanupService(
            new ServiceCollection().AddSingleton<IOutboxRepository>(cleanRepo).BuildServiceProvider(),
            Options.Create(new OutboxCleanupOptions { Enabled = true, BatchSize = 0, RetentionPeriod = TimeSpan.FromDays(1), CleanupInterval = TimeSpan.FromHours(1) }),
            NullLogger<OutboxCleanupService>.Instance,
            cleanClock);
        using var cleanCts = new CancellationTokenSource();
        await cleanSvc.StartAsync(cleanCts.Token);
        for (int attempt = 0; attempt < 100 && !firstPurgeTcs.Task.IsCompleted; attempt++)
        {
            await Task.Delay(15);
            if (!firstPurgeTcs.Task.IsCompleted)
            {
                cleanClock.Advance(TimeSpan.FromHours(1));
            }
        }
        await firstPurgeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(30);
        cleanBatchSeen.Should().Be(0);
        Volatile.Read(ref cleanCalls).Should().Be(1); // Must NOT advance to 2 without FakeTimeProvider advancing >= 50ms!
        for (int attempt = 0; attempt < 100 && !secondPurgeTcs.Task.IsCompleted; attempt++)
        {
            cleanClock.Advance(TimeSpan.FromMilliseconds(55));
            await Task.Delay(15);
        }
        await secondPurgeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Volatile.Read(ref cleanCalls).Should().BeGreaterThanOrEqualTo(2);
        await cleanCts.CancelAsync();
        await cleanSvc.StopAsync(CancellationToken.None);

        // purged < target breaks early
        int shortCalls = 0;
        var shortPurgeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cleanRepo.OnPurge = (_, _, _) =>
        {
            Interlocked.Increment(ref shortCalls);
            shortPurgeTcs.TrySetResult();
            return ValueTask.FromResult(0);
        };
        var shortClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        using var shortSvc = new OutboxCleanupService(
            new ServiceCollection().AddSingleton<IOutboxRepository>(cleanRepo).BuildServiceProvider(),
            Options.Create(new OutboxCleanupOptions { Enabled = true, BatchSize = 5, CleanupInterval = TimeSpan.FromHours(1) }),
            NullLogger<OutboxCleanupService>.Instance,
            shortClock);
        using var shortCts = new CancellationTokenSource();
        await shortSvc.StartAsync(shortCts.Token);
        for (int attempt = 0; attempt < 100 && !shortPurgeTcs.Task.IsCompleted; attempt++)
        {
            await Task.Delay(15);
            if (!shortPurgeTcs.Task.IsCompleted)
            {
                shortClock.Advance(TimeSpan.FromHours(1));
            }
        }
        await shortPurgeTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        shortClock.Advance(TimeSpan.FromMilliseconds(100));
        await Task.Delay(30);
        Volatile.Read(ref shortCalls).Should().Be(1);
        await shortCts.CancelAsync();
        await shortSvc.StopAsync(CancellationToken.None);

        // 5. OutboxHealthCheck with custom IErrorSanitizer
        var customSan = Substitute.For<IErrorSanitizer>();
        customSan.Sanitize(Arg.Any<Exception>()).Returns("CUSTOM-SAN");
        var hcServices = new ServiceCollection();
        hcServices.AddSingleton<IErrorSanitizer>(customSan);
        var hcClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var hcChan = new OutboxChannel(NullLogger<OutboxChannel>.Instance, new StubPublisher(), Options.Create(new OutboxDispatcherOptions()), Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics(), hcServices.BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(), customSan, hcClock);
        var hcPoller = new AdaptivePoller(new ServiceCollection().AddSingleton<IOutboxRepository>(new StubRepo()).BuildServiceProvider(), hcChan, Options.Create(new OutboxDispatcherOptions()), NullLogger<AdaptivePoller>.Instance, new OutboxMetrics(), hcClock);
        var hcBg = new OutboxDispatcherBackgroundService(NullLogger<OutboxDispatcherBackgroundService>.Instance, hcPoller, hcChan, Options.Create(new OutboxDispatcherOptions()), hcClock);
        hcServices.AddSingleton<IHostedService>(hcBg);
        using var hcSp = hcServices.BuildServiceProvider();
        await hcBg.StartAsync(CancellationToken.None);
        for (int w = 0; w < 200 && !hcBg.IsRunning; w++)
        {
            await Task.Delay(10);
        }
        var hc = new OutboxHealthCheck(hcSp, new StubRepo { OnPending = _ => throw new InvalidOperationException("err") }, Options.Create(new OutboxHealthCheckOptions()));
        var hcRes2 = await hc.CheckHealthAsync(new HealthCheckContext());
        hcRes2.Data["error"].Should().Be("CUSTOM-SAN");
        await hcBg.StopAsync(CancellationToken.None);

        // 6. OutboxCloudEventExtensions: dataSchema precedence, empty headers, Time preserved, data_base64 JSON
        var hdrBoth = Encoding.UTF8.GetBytes("{\"ce-dataschema\":\"https://hdr\"}");
        var ceMsg = new OutboxMessage(Guid.NewGuid(), "t", new byte[] { 1, 2 }, null, null, hdrBoth, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        ceMsg.ToCloudEventEnvelope(dataSchema: "https://explicit").DataSchema.Should().Be("https://explicit");
        var emptyDictEnv = (ceMsg with { Headers = "{}"u8.ToArray() }).ToCloudEventEnvelope();
        emptyDictEnv.ExtensionAttributes.Should().BeNull();
        var bwCe = new ArrayBufferWriter<byte>();
        ceMsg.WriteCloudEventJson(bwCe, dataContentType: "application/octet-stream");
        Encoding.UTF8.GetString(bwCe.WrittenSpan).Should().Contain("\"data_base64\":");
        var tsFixed = new DateTimeOffset(2025, 1, 2, 3, 4, 5, TimeSpan.Zero);
        (new OutboxCloudEventEnvelope { Id = Guid.NewGuid().ToString(), Source = "s", Type = "t", Time = tsFixed }).ToOutboxMessage().CreatedAt.Should().Be(tsFixed);

        // 7. DefaultOutbox: deliverAt beyond MaxMessageAge error message, CompanyId precedence over x-company-id, no duplicate tenant/company/trace headers, reentrancy, >65536 header buffer reset
        var clockOut = new FakeTimeProvider(new DateTimeOffset(2026, 12, 18, 12, 0, 0, TimeSpan.Zero));
        var storedList = new List<OutboxMessage>();
        var repoOut = new StubRepo { OnInsert = m => storedList.Add(m) };
        DefaultOutbox? sutOut = null;
        var serReentrant = new StubSerializer((obj, buf) =>
        {
            if (obj is KillItem ki && ki.Name == "outer" && sutOut is not null)
            {
                sutOut.StoreAsync(new KillItem("inner"), new SimpleTx(), new OutboxMessageMetadata(null, null, null, "t-in", "c-in"), null).AsTask().GetAwaiter().GetResult();
            }
            buf.Write("{\"k\":1}"u8);
        });
        sutOut = new DefaultOutbox(
            repoOut,
            serReentrant,
            resolverStub,
            Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromHours(1), MaxHeaderSizeInBytes = 200_000 }),
            new OutboxMetrics(),
            clockOut);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            sutOut.StoreAsync(new KillItem("far"), new SimpleTx(), default, deliverAt: clockOut.GetUtcNow().AddHours(2)).AsTask());

        using var actSrc = new ActivitySource("kill.test.src2");
        using var actList = new ActivityListener { ShouldListenTo = _ => true, Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData };
        ActivitySource.AddActivityListener(actList);
        using (var act = actSrc.StartActivity("outbox-test"))
        {
            act!.TraceStateString = "rojo=1";
            var kvExisting = new MetadataEntry[]
            {
                new("tenant-id", "t-hdr"),
                new("company-id", "c-hdr"),
                new("x-company-id", "x-comp"),
                new("traceparent", "00-11111111111111111111111111111111-1111111111111111-01"),
                new("tracestate", "custom=1")
            };
            var metaDup = new OutboxMessageMetadata(null, null, null, "t-prop", "c-prop", kvExisting);
            await sutOut.StoreAsync(new KillItem("outer"), new SimpleTx(), metaDup, null);
        }

        storedList.Should().HaveCount(2); // inner + outer
        var outerMsg = storedList[1];
        outerMsg.CompanyId.Should().Be("c-prop");
        using (var hDoc = JsonDocument.Parse(outerMsg.Headers))
        {
            hDoc.RootElement.TryGetProperty("x-tenant-id", out _).Should().BeFalse();
            hDoc.RootElement.EnumerateObject().Count(p => p.Name == "traceparent").Should().Be(1);
            hDoc.RootElement.EnumerateObject().Count(p => p.Name == "tracestate").Should().Be(1);
            hDoc.RootElement.GetProperty("tracestate").GetString().Should().Be("custom=1");
        }

        // Large header > 65536 bytes hits ArrayPoolBufferWriter capacity > 65536 cleanup branch
        var bigKv = new MetadataEntry[] { new("big", new string('Z', 70_000)) };
        await sutOut.StoreAsync(new KillItem("big"), new SimpleTx(), new OutboxMessageMetadata(null, null, null, bigKv), null);

        // 8. OutboxChannel: canceled token uses graceCts on MarkAsDispatchedAsync & HandleFailureAsync, header array/object/malformed parsing, companyid alias
        var chanClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var failedMsgs = new List<(string Error, CancellationToken Ct)>();
        var dispTokens = new List<CancellationToken>();
        var chanRepo = new StubRepo
        {
            OnMarkDispatched = (_, ct) => dispTokens.Add(ct),
            OnMarkFailed = (_, err, _, ct) => failedMsgs.Add((err, ct))
        };
        var scChan = new ServiceCollection();
        scChan.AddSingleton<IOutboxRepository>(chanRepo);
        using var spChan = scChan.BuildServiceProvider();

        using var cancelAfterRun = new CancellationTokenSource();
        int chanIdx = 0;
        var chanPub = new StubPublisher
        {
            OnPublish = (_, _, _) =>
            {
                if (++chanIdx == 2) cancelAfterRun.Cancel();
                return Task.FromResult(chanIdx == 1 ? DispatchResult.Ok() : DispatchResult.FailFatal(new InvalidOperationException("fatal-chan")));
            }
        };
        var chan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            chanPub,
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false, MaxRetryCount = 3 }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spChan.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            chanClock);
        var mOk = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, Encoding.UTF8.GetBytes("{\"arr\":[1,2],\"obj\":{\"k\":1},\"companyid\":\"cid-9\"}"), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var mFail = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var mBadHdr = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, Encoding.UTF8.GetBytes("{bad-json"), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        await chan.WriteAsync(mBadHdr, CancellationToken.None);
        await chan.WriteAsync(mOk, CancellationToken.None);
        await chan.WriteAsync(mFail, CancellationToken.None);
        chan.Complete();
        await chan.ProcessMessagesAsync(cancelAfterRun.Token);
        dispTokens.Should().ContainSingle(ct => !ct.IsCancellationRequested);
        failedMsgs.Should().Contain(f => f.Error.Contains("Failed to deserialize headers"));
        failedMsgs.Should().ContainSingle(f => !f.Ct.IsCancellationRequested && f.Error.Contains("fatal-chan"));

        // Non-reentrant header overflow catch cleanup + subsequent valid store
        var smallHdrOutbox = new DefaultOutbox(
            repoOut,
            new DefaultOutboxJsonSerializer(),
            resolverStub,
            Options.Create(new OutboxRuntimeOptions { MaxHeaderSizeInBytes = 10 }),
            new OutboxMetrics(),
            clockOut);
        await Assert.ThrowsAsync<OutboxHeadersTooLargeException>(() => smallHdrOutbox.StoreAsync(new KillItem("overflow"), new SimpleTx(), new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("k", "123456789012345") }), null).AsTask());
        await smallHdrOutbox.StoreAsync(new KillItem("ok-after"), new SimpleTx(), new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("a", "b") }), null);

        // AutoLeaseRenewal: 1 fast message fails/removed from activeInFlight while 2nd slow message triggers heartbeat renewal ONLY for 2nd message
        var renewClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var renewedSnapshots = new List<IReadOnlyList<OutboxMessage>>();
        var gateFast = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gateSlow = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewRepo = new StubRepo
        {
            OnRenew = (msgs, _, _) => renewedSnapshots.Add(msgs.ToList())
        };
        var scRenew = new ServiceCollection();
        scRenew.AddSingleton<IOutboxRepository>(renewRepo);
        using var spRenew = scRenew.BuildServiceProvider();

        var mFast = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var mSlow = new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var renewPub = new StubPublisher
        {
            OnPublish = async (m, _, _) =>
            {
                if (m.Id == mFast.Id)
                {
                    gateFast.TrySetResult();
                    return DispatchResult.FailFatal(new InvalidOperationException("fast-fail"));
                }
                await gateSlow.Task;
                return DispatchResult.Ok();
            }
        };
        using var renewCts = new CancellationTokenSource();
        var renewChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            renewPub,
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = true, LeaseRenewalInterval = TimeSpan.FromMilliseconds(50), BatchSize = 200 }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spRenew.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            renewClock);
        await renewChan.WriteAsync(mFast, CancellationToken.None);
        await renewChan.WriteAsync(mSlow, CancellationToken.None);
        var loopTask = renewChan.ProcessMessagesAsync(renewCts.Token);
        await gateFast.Task;
        await Task.Delay(50);
        renewClock.Advance(TimeSpan.FromMilliseconds(60));
        await Task.Delay(40);
        gateSlow.TrySetResult();
        await Task.Delay(40);
        renewChan.Complete();
        await renewCts.CancelAsync();
        await loopTask;
        renewedSnapshots.Should().Contain(s => s.Count == 1 && s[0].Id == mSlow.Id);
    }

    [Fact]
    public async Task OutboxCore_OptionsCleanupChannelAccessorsAndCloudEvents_KillFinalMutantsToOver95()
    {
        // 1. OutboxOptions.UseBroker retry overloads register IBrokerPublisher on Services immediately + null guards
        var policy = new ExponentialBackoffRetryPolicy(TimeSpan.FromMilliseconds(1), 2, 2.0, TimeSpan.FromMilliseconds(5));
        var scOpt = new ServiceCollection();
        scOpt.AddLogging();
        scOpt.AddSingleton<StubPublisher>();
        scOpt.AddOutbox(o =>
        {
            o.UseBroker<StubPublisher>(policy);
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
            Action nullRg = () => o.RouteGroup((IEnumerable<string>)null!);
            nullRg.Should().Throw<ArgumentNullException>().WithParameterName("messageTypeAliases");
            Action nullRouter = () => o.UseTenantBrokerRouter((ITenantBrokerRouter)null!);
            nullRouter.Should().Throw<ArgumentNullException>().WithParameterName("router");
        });

        var scOpt2 = new ServiceCollection();
        scOpt2.AddLogging();
        scOpt2.AddOutbox(o =>
        {
            o.UseBroker(_ => new StubPublisher(), policy);
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
        });

        var scOpt3 = new ServiceCollection();
        scOpt3.AddLogging();
        scOpt3.AddOutbox(o =>
        {
            o.UseBroker(new StubPublisher(), policy);
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
        });

        // 2. DefaultErrorSanitizer nested AggregateException depth >= 1
        var san = new DefaultErrorSanitizer();
        var agg = new AggregateException("outer-agg", new InvalidOperationException("inner-1"), new AggregateException("mid-agg", new InvalidOperationException("inner-2")));
        var sanitized = san.Sanitize(agg);
        sanitized.Should().Contain("outer-agg").And.Contain("inner-1").And.Contain("inner-2");

        // 3. OutboxChannel.BuildMetadata keeps message.TenantId when x-tenant-id header also exists
        var msgTenantWin = new OutboxMessage(
            Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null)
        {
            TenantId = "t-msg",
            CompanyId = "c-msg"
        };
        var builtMeta = OutboxChannel.BuildMetadata(msgTenantWin, new Dictionary<string, string>
        {
            ["x-tenant-id"] = "t-hdr",
            ["x-company-id"] = "c-hdr"
        });
        builtMeta.TenantId.Should().Be("t-msg");
        builtMeta.CompanyId.Should().Be("c-msg");

        // 4. OutboxChannel: all messages fail (MarkAsDispatchedAsync NOT called!) + ParseHeadersFast primitives/nested/array
        int markDispCount = 0;
        var allFailRepo = new StubRepo { OnMarkDispatched = (_, _) => markDispCount++ };
        var scFail = new ServiceCollection();
        scFail.AddSingleton<IOutboxRepository>(allFailRepo);
        using var spFail = scFail.BuildServiceProvider();
        var failPub = new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(DispatchResult.FailFatal(new InvalidOperationException("fail-all"))) };
        var failChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            failPub,
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false, MaxRetryCount = 2 }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spFail.GetRequiredService<IServiceScopeFactory>(),
            san,
            TimeProvider.System);
        var richHdrBytes = Encoding.UTF8.GetBytes("{\"str\":\"v\",\"num\":42,\"flag\":true,\"nul\":null,\"obj\":{\"a\":[1,2]},\"arr\":[{\"k\":1},false]}");
        await failChan.WriteAsync(new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, richHdrBytes, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        await failChan.WriteAsync(new OutboxMessage(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, richHdrBytes, DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        failChan.Complete();
        await failChan.ProcessMessagesAsync(CancellationToken.None);
        markDispCount.Should().Be(0);

        // 5. OutboxCleanupService: BatchSize=0 returning 0 breaks at 1 call (targetBatchSize=1); full 10-batch drain stops at MaxDrainBatchesPerCycle=10
        int zeroRetCalls = 0;
        var zeroClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var zeroRepo = new StubRepo { OnPurge = (_, _, _) => { zeroRetCalls++; return ValueTask.FromResult(0); } };
        using var zeroSvc = new OutboxCleanupService(
            new ServiceCollection().AddSingleton<IOutboxRepository>(zeroRepo).BuildServiceProvider(),
            Options.Create(new OutboxCleanupOptions { Enabled = true, BatchSize = 0, CleanupInterval = TimeSpan.FromHours(1) }),
            NullLogger<OutboxCleanupService>.Instance,
            zeroClock);
        using var zeroCts = new CancellationTokenSource();
        await zeroSvc.StartAsync(zeroCts.Token);
        await Task.Delay(20);
        zeroClock.Advance(TimeSpan.FromHours(1));
        await Task.Delay(30);
        zeroClock.Advance(TimeSpan.FromMilliseconds(100));
        await Task.Delay(30);
        zeroRetCalls.Should().Be(1);
        await zeroCts.CancelAsync();
        await zeroSvc.StopAsync(CancellationToken.None);

        int tenCalls = 0;
        var tenBatchArrived = new SemaphoreSlim(0);
        var tenClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var tenRepo = new StubRepo { OnPurge = (_, bs, _) => { tenCalls++; tenBatchArrived.Release(); return ValueTask.FromResult(bs); } };
        using var tenSvc = new OutboxCleanupService(
            new ServiceCollection().AddSingleton<IOutboxRepository>(tenRepo).BuildServiceProvider(),
            Options.Create(new OutboxCleanupOptions { Enabled = true, BatchSize = 1, CleanupInterval = TimeSpan.FromHours(1) }),
            NullLogger<OutboxCleanupService>.Instance,
            tenClock);
        using var tenCts = new CancellationTokenSource();
        await tenSvc.StartAsync(tenCts.Token);
        await Task.Delay(30);
        tenClock.Advance(TimeSpan.FromHours(1));
        for (int b = 0; b < 10; b++)
        {
            (await tenBatchArrived.WaitAsync(TimeSpan.FromSeconds(5))).Should().BeTrue();
            if (b < 9)
            {
                await Task.Delay(15);
                tenClock.Advance(TimeSpan.FromMilliseconds(55));
            }
        }
        await Task.Delay(50);
        tenClock.Advance(TimeSpan.FromMilliseconds(55));
        await Task.Delay(50);
        tenCalls.Should().Be(10);
        await tenCts.CancelAsync();
        await tenSvc.StopAsync(CancellationToken.None);

        // 6. AmbientOutboxTransactionContextAccessor: out-of-order dispose, double dispose, null guard
        var txAcc = new AmbientOutboxTransactionContextAccessor();
        Action nullTx = () => _ = txAcc.BeginScope(null!);
        nullTx.Should().Throw<ArgumentNullException>().WithParameterName("context");
        var tx1 = new SimpleTx();
        var tx2 = new SimpleTx();
        var tx3 = new SimpleTx();
        var ts1 = txAcc.BeginScope(tx1);
        var ts2 = txAcc.BeginScope(tx2);
        var ts3 = txAcc.BeginScope(tx3);
        txAcc.Current.Should().BeSameAs(tx3);
        ts2.Dispose(); // out-of-order!
        txAcc.Current.Should().BeSameAs(tx3);
        ts3.Dispose(); // skips already-disposed ts2 and restores ts1!
        txAcc.Current.Should().BeSameAs(tx1);
        ts3.Dispose(); // idempotent double dispose
        ts1.Dispose();
        txAcc.Current.Should().BeNull();

        // 7. ExponentialBackoffPolicy clamping & RetryDispatcherInterceptor null TimeProvider
        var expPol = new ExponentialBackoffPolicy(10, int.MaxValue);
        expPol.GetNextDelay(30).Should().Be(TimeSpan.FromHours(24));
        var retryNoClock = new RetryDispatcherInterceptor(
            new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(DispatchResult.Ok()) },
            policy,
            new CircuitBreakerState(5),
            NullLogger<RetryDispatcherInterceptor>.Instance,
            timeProvider: null);
        (await retryNoClock.PublishRawAsync(msgTenantWin, new OutboxMessageMetadata(), new DispatchContext(CancellationToken.None, 0))).Success.Should().BeTrue();

        // 8. OutboxCloudEventEnvelope & Extensions: empty headers & whitespace dataContentType & specversion 1.0
        var emptyHdrMsg = new OutboxMessage(Guid.NewGuid(), "t", new byte[] { 1, 2 }, null, null, Array.Empty<byte>(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        var bwCe = new ArrayBufferWriter<byte>();
        emptyHdrMsg.WriteCloudEventJson(bwCe, dataContentType: "   ");
        var jsonCe = Encoding.UTF8.GetString(bwCe.WrittenSpan);
        jsonCe.Should().Contain("\"specversion\":\"1.0\"").And.Contain("\"data_base64\":");
        emptyHdrMsg.ToCloudEventEnvelope(dataContentType: "   ").DataContentType.Should().Be("application/octet-stream");
    }

    [Fact]
    public async Task OutboxCore_FinalOptionsChannelDispatcherCircuitBreakerAndCloudEvents_KillToOver95()
    {
        // 1. OutboxOptions non-retry UseBroker overloads register IBrokerPublisher on Services immediately + DI pre-registered & HasRoutes=false & DispatchContextAccessor
        var sc1 = new ServiceCollection();
        sc1.AddLogging();
        sc1.AddSingleton<StubPublisher>();
        sc1.AddOutbox(o =>
        {
            o.UseBroker<StubPublisher>();
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
        });
        using var sp1 = sc1.BuildServiceProvider();
        sp1.GetService<IOutboxDispatchContextAccessor>().Should().NotBeNull();
        sp1.GetRequiredService<IBrokerSelector>().Should().BeOfType<DefaultBrokerSelector>();
        ((DefaultBrokerSelector)sp1.GetRequiredService<IBrokerSelector>()).HasRoutes.Should().BeFalse();

        var sc2 = new ServiceCollection();
        sc2.AddLogging();
        sc2.AddOutbox(o =>
        {
            o.UseBroker(_ => new StubPublisher());
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
        });

        var sc3 = new ServiceCollection();
        sc3.AddLogging();
        var prePub = new StubPublisher();
        sc3.AddSingleton<IBrokerPublisher>(prePub);
        sc3.AddOutbox(o =>
        {
            o.UseBroker(new StubPublisher());
            o.Services.Should().Contain(sd => sd.ServiceType == typeof(IBrokerPublisher));
        });
        using var sp3 = sc3.BuildServiceProvider();
        sp3.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(prePub);

        // 2. DefaultOutbox: batch StoreAsync, MaxMessageAge exception text, "company-id" alias, reentrancy isolation
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var storedAll = new List<OutboxMessage>();
        var resolver = Substitute.For<IOutboxMessageTypeResolver>();
        resolver.TryGetAlias(typeof(KillItem), out Arg.Any<string?>()).Returns(c => { c[1] = "kill.item"; return true; });
        var repo = new StubRepo { OnInsert = m => storedAll.Add(m), OnInsertBatch = b => storedAll.AddRange(b.ToArray()) };

        DefaultOutbox? reentrantOutbox = null;
        var reSer = new StubSerializer((obj, buf) =>
        {
            if (obj is KillItem ki && ki.Name == "outer-r" && reentrantOutbox is not null)
            {
                reentrantOutbox.StoreAsync(
                    new KillItem("inner-r"),
                    new SimpleTx(),
                    new OutboxMessageMetadata(null, null, null, "t-in", "c-in", new MetadataEntry[] { new("k-in", "v-in") }),
                    null).AsTask().GetAwaiter().GetResult();
            }
            buf.Write("{\"x\":1}"u8);
        });
        reentrantOutbox = new DefaultOutbox(
            repo, reSer, resolver, Options.Create(new OutboxRuntimeOptions { MaxMessageAge = TimeSpan.FromMinutes(10) }), new OutboxMetrics(), clock);

        var farEx = await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            reentrantOutbox.StoreAsync(new KillItem("far"), new SimpleTx(), default, clock.GetUtcNow().AddMinutes(20)).AsTask());
        farEx.Message.Should().Contain("OutboxRuntimeOptions.MaxMessageAge");

        await reentrantOutbox.StoreAsync(
            (ReadOnlyMemory<KillItem>)new[] { new KillItem("b1"), new KillItem("b2") }.AsMemory(),
            new SimpleTx());
        storedAll.Should().HaveCount(2);

        await reentrantOutbox.StoreAsync(
            new KillItem("hdr-comp"),
            new SimpleTx(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("company-id", "comp-via-hdr") }),
            null);
        storedAll[^1].CompanyId.Should().Be("comp-via-hdr");

        storedAll.Clear();
        await reentrantOutbox.StoreAsync(
            new KillItem("outer-r"),
            new SimpleTx(),
            new OutboxMessageMetadata(null, null, null, "t-out", "c-out", new MetadataEntry[] { new("k-out", "v-out") }),
            null);
        storedAll.Should().HaveCount(2);
        Encoding.UTF8.GetString(storedAll[0].Headers.Span).Should().Contain("\"k-in\":\"v-in\"").And.NotContain("k-out");
        Encoding.UTF8.GetString(storedAll[1].Headers.Span).Should().Contain("\"k-out\":\"v-out\"").And.NotContain("k-in");

        // 3. OutboxMessageBuilder WithCompanyId parameter name & header value
        var built = new OutboxMessageBuilder<KillItem>(reentrantOutbox, new KillItem("b")).WithCompanyId("comp-9");
        await built.WithTransaction(new SimpleTx()).StoreAsync();
        storedAll[^1].CompanyId.Should().Be("comp-9");
        Encoding.UTF8.GetString(storedAll[^1].Headers.Span).Should().Contain("\"x-company-id\":\"comp-9\"");

        // 4. OutboxHealthCheck break when first IHostedService is running OutboxDispatcherBackgroundService and second is stopped
        var scHc = new ServiceCollection();
        using var spPre = scHc.BuildServiceProvider();
        var hcClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var hcChan = new OutboxChannel(NullLogger<OutboxChannel>.Instance, new StubPublisher(), Options.Create(new OutboxDispatcherOptions()), Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics(), spPre.GetRequiredService<IServiceScopeFactory>(), new DefaultErrorSanitizer(), hcClock);
        var hcPoller = new AdaptivePoller(spPre, hcChan, Options.Create(new OutboxDispatcherOptions()), NullLogger<AdaptivePoller>.Instance, new OutboxMetrics(), hcClock);
        var bgRunning = new OutboxDispatcherBackgroundService(NullLogger<OutboxDispatcherBackgroundService>.Instance, hcPoller, hcChan, Options.Create(new OutboxDispatcherOptions()), hcClock);
        var bgStopped = new OutboxDispatcherBackgroundService(NullLogger<OutboxDispatcherBackgroundService>.Instance, hcPoller, hcChan, Options.Create(new OutboxDispatcherOptions()), hcClock);
        scHc.AddSingleton<IHostedService>(bgRunning);
        scHc.AddSingleton<IHostedService>(bgStopped);
        using var spHc = scHc.BuildServiceProvider();
        await bgRunning.StartAsync(CancellationToken.None);
        for (int w = 0; w < 200 && !bgRunning.IsRunning; w++) await Task.Delay(10);
        var hcMulti = new OutboxHealthCheck(spHc, new StubRepo(), Options.Create(new OutboxHealthCheckOptions()));
        var resMulti = await hcMulti.CheckHealthAsync(new HealthCheckContext());
        resMulti.Status.Should().Be(HealthStatus.Healthy);
        await bgRunning.StopAsync(CancellationToken.None);

        // 5. OutboxChannel: scope dispatch accessor fallback, renewalBusy overlap, empty activeInFlight tick, live non-canceled graceCts token, batch capped at 100
        var scopeAccessor = Substitute.For<IOutboxDispatchContextAccessor>();
        var scopeList = new List<OutboxDispatchTenantContext>();
        scopeAccessor.BeginScope(Arg.Do<OutboxDispatchTenantContext>(c => scopeList.Add(c))).Returns(Substitute.For<IDisposable>());
        var dispBatches = new List<int>();
        using var liveFailCts = new CancellationTokenSource();
        CancellationToken? seenFailToken = null;
        var chanRepo = new StubRepo
        {
            OnMarkDispatched = (msgs, _) => dispBatches.Add(msgs.Count),
            OnMarkFailed = (_, _, _, ct) =>
            {
                seenFailToken = ct;
                liveFailCts.Cancel();
            }
        };
        var scChan = new ServiceCollection();
        scChan.AddSingleton<IOutboxRepository>(chanRepo);
        scChan.AddSingleton<IOutboxDispatchContextAccessor>(scopeAccessor);
        using var spChan = scChan.BuildServiceProvider();

        var chanPub = new StubPublisher
        {
            OnPublish = (m, _, _) => Task.FromResult(m.MessageType == "fail" ? DispatchResult.FailFatal(new InvalidOperationException("x")) : DispatchResult.Ok())
        };
        var chan105 = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            chanPub,
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false, BatchSize = 200, MaxRetryCount = 2 }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spChan.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            TimeProvider.System,
            dispatchContextAccessor: null);
        for (int i = 0; i < 105; i++)
        {
            await chan105.WriteAsync(new OutboxMessage(Guid.NewGuid(), "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null) { TenantId = "t-s" }, CancellationToken.None);
        }
        chan105.Complete();
        await chan105.ProcessMessagesAsync(CancellationToken.None);
        dispBatches[0].Should().Be(100);
        dispBatches[1].Should().Be(5);
        scopeList.Should().HaveCount(105);

        // Live non-cancelled token in HandleFailureAsync is passed through directly (NOT replaced by graceCts!)
        var failChanLive = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance, chanPub, Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false, MaxRetryCount = 2 }), Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics(), spChan.GetRequiredService<IServiceScopeFactory>(), new DefaultErrorSanitizer(), TimeProvider.System);
        await failChanLive.WriteAsync(new OutboxMessage(Guid.NewGuid(), "fail", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        failChanLive.Complete();
        await failChanLive.ProcessMessagesAsync(liveFailCts.Token);
        seenFailToken.HasValue.Should().BeTrue();
        seenFailToken!.Value.IsCancellationRequested.Should().BeTrue();

        // Renewal overlap (`renewalBusy == 1` skips overlapping tick!)
        var renewGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pubHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int renewCalls = 0;
        var renewClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var busyRepo = new StubRepo
        {
            OnRenewAsync = async (msgs, _, _) =>
            {
                renewCalls++;
                await renewGate.Task.ConfigureAwait(false);
                return msgs.Count;
            }
        };
        var scBusy = new ServiceCollection();
        scBusy.AddSingleton<IOutboxRepository>(busyRepo);
        using var spBusy = scBusy.BuildServiceProvider();
        var busyChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            new StubPublisher { OnPublish = async (_, _, _) => { await pubHold.Task; return DispatchResult.Ok(); } },
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = true, LeaseRenewalInterval = TimeSpan.FromMilliseconds(50) }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spBusy.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            renewClock);
        await busyChan.WriteAsync(new OutboxMessage(Guid.NewGuid(), "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        busyChan.Complete();
        var busyTask = busyChan.ProcessMessagesAsync(CancellationToken.None);
        await Task.Delay(30);
        renewClock.Advance(TimeSpan.FromMilliseconds(55)); // starts 1st renewal, blocks on renewGate
        await Task.Delay(30);
        renewClock.Advance(TimeSpan.FromMilliseconds(55)); // 2nd tick MUST skip because renewalBusy == 1!
        await Task.Delay(20);
        renewCalls.Should().Be(1);
        renewGate.TrySetResult();
        pubHold.TrySetResult();
        await busyTask;

        // 6. CircuitBreakerState RecordSuccess + RecordFailure reset _halfOpenProbeInFlight
        var cbClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cb = new CircuitBreakerState(1, TimeSpan.FromSeconds(10), cbClock);
        cb.RecordFailure(); // Open
        cb.AllowRequest().Should().BeFalse();
        cbClock.Advance(TimeSpan.FromSeconds(11));
        cb.AllowRequest().Should().BeTrue(); // HalfOpen probe 1
        cb.AllowRequest().Should().BeFalse(); // probe in flight
        cb.RecordSuccess(); // closes and clears _halfOpenProbeInFlight
        cb.RecordFailure(); // re-opens
        cbClock.Advance(TimeSpan.FromSeconds(11));
        cb.AllowRequest().Should().BeTrue(); // HalfOpen probe 2
        cb.RecordFailure(); // re-opens and clears _halfOpenProbeInFlight
        cbClock.Advance(TimeSpan.FromSeconds(11));
        cb.AllowRequest().Should().BeTrue();

        // 7. RetryDispatcherInterceptor with null TimeProvider performs real retry delay
        int rAttempt = 0;
        var retryNoClock = new RetryDispatcherInterceptor(
            new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(++rAttempt == 1 ? DispatchResult.FailAndRetry(new InvalidOperationException("tmp")) : DispatchResult.Ok()) },
            new ExponentialBackoffRetryPolicy(TimeSpan.FromMilliseconds(1), 2, 2.0, TimeSpan.FromMilliseconds(5)),
            new CircuitBreakerState(5),
            NullLogger<RetryDispatcherInterceptor>.Instance,
            timeProvider: null);
        (await retryNoClock.PublishRawAsync(storedAll[^1], new OutboxMessageMetadata(), new DispatchContext(CancellationToken.None, 0))).Success.Should().BeTrue();
        rAttempt.Should().Be(2);

        // 8. ManualOutboxDispatcher with DefaultBrokerSelector routed vs fallback
        var routedPub = new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(DispatchResult.Ok()) };
        var defPub = new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(DispatchResult.Ok()) };
        int routedCalls = 0, defCalls = 0;
        routedPub.OnPublish = (_, _, _) => { routedCalls++; return Task.FromResult(DispatchResult.Ok()); };
        defPub.OnPublish = (_, _, _) => { defCalls++; return Task.FromResult(DispatchResult.Ok()); };
        var dSelector = new DefaultBrokerSelector(defPub, new Dictionary<string, IBrokerPublisher> { ["routed.evt"] = routedPub });
        var mList = new List<OutboxMessage>
        {
            new(Guid.NewGuid(), "routed.evt", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null),
            new(Guid.NewGuid(), "other.evt", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null)
        };
        var stubManRepo = new StubRepo { OnFetch = (_, _) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(mList) };
        var scMan = new ServiceCollection();
        scMan.AddSingleton<IBrokerSelector>(dSelector);
        using var spMan = scMan.BuildServiceProvider();
        var manResolver = Substitute.For<IOutboxMessageTypeResolver>();
        manResolver.Resolve(Arg.Any<string>()).Returns(typeof(KillItem));
        var manual = new ManualOutboxDispatcher(spMan, defPub, manResolver);
        (await manual.DispatchPendingAsync(stubManRepo, 10)).Should().Be(2);
        routedCalls.Should().Be(1);
        defCalls.Should().Be(1);

        // 9. OutboxCloudEventEnvelope.SpecVersion default
        new OutboxCloudEventEnvelope { Id = "1", Source = "s", Type = "t" }.SpecVersion.Should().Be("1.0");
    }

    [Fact]
    public async Task OutboxCore_AccessorsChannelHeadersDispatcherRetryCloudEventsAndDi_KillToOver95()
    {
        // 1. AmbientOutboxDispatchContextAccessor & AmbientOutboxTransactionContextAccessor out-of-order / cross-task dispose
        var dispAcc = new AmbientOutboxDispatchContextAccessor();
        var dc0 = new OutboxDispatchTenantContext("t0", "c0", "TENANT");
        var dc1 = new OutboxDispatchTenantContext("t1", "c1", "TENANT");
        var dc2 = new OutboxDispatchTenantContext("t2", "c2", "TENANT");
        using (var ds0 = dispAcc.BeginScope(dc0))
        {
            var ds1 = dispAcc.BeginScope(dc1);
            await Task.Run(() => ds1.Dispose()); // ds1 disposed in child flow; parent still points to ds1!
            dispAcc.Current.Should().Be(dc0);
            var ds2 = dispAcc.BeginScope(dc2);
            dispAcc.Current.Should().Be(dc2);
            ds2.Dispose();
            dispAcc.Current.Should().Be(dc0);

            var dsMid = dispAcc.BeginScope(dc1);
            var dsTop = dispAcc.BeginScope(dc2);
            dsMid.Dispose();
            dsTop.Dispose();
            dispAcc.Current.Should().Be(dc0);
        }
        dispAcc.Current.Should().BeNull();

        var txAcc = new AmbientOutboxTransactionContextAccessor();
        var tx0 = new SimpleTx();
        var tx1 = new SimpleTx();
        var tx2 = new SimpleTx();
        using (var ts0 = txAcc.BeginScope(tx0))
        {
            var ts1 = txAcc.BeginScope(tx1);
            await Task.Run(() => ts1.Dispose());
            txAcc.Current.Should().BeSameAs(tx0);
            var ts2 = txAcc.BeginScope(tx2);
            txAcc.Current.Should().BeSameAs(tx2);
            ts2.Dispose();
            txAcc.Current.Should().BeSameAs(tx0);

            var tsMid = txAcc.BeginScope(tx1);
            var tsTop = txAcc.BeginScope(tx2);
            tsMid.Dispose();
            tsTop.Dispose();
            txAcc.Current.Should().BeSameAs(tx0);
        }
        txAcc.Current.Should().BeNull();

        // 2. OutboxServiceCollectionExtensions: UseBroker wins in IBrokerSelector when both exist; Routes.Count == 0 skips SelectorBrokerPublisher
        var prePub = new StubPublisher();
        var factoryPub = new StubPublisher();
        var scDi = new ServiceCollection();
        scDi.AddLogging();
        scDi.AddSingleton<IOutboxRepository>(new StubRepo());
        scDi.AddSingleton<IBrokerPublisher>(prePub);
        scDi.AddOutbox(o => o.UseBroker(_ => factoryPub));
        using var spDi = scDi.BuildServiceProvider();
        spDi.GetRequiredService<IBrokerPublisher>().Should().BeSameAs(prePub);
        var dummyDiMsg = new OutboxMessage(Guid.NewGuid(), "x", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null);
        spDi.GetRequiredService<IBrokerSelector>().GetPublisher(dummyDiMsg).Should().BeSameAs(factoryPub);

        var scNoRoutes = new ServiceCollection();
        scNoRoutes.AddLogging();
        scNoRoutes.AddOutbox(_ => { });
        using var spNoRoutes = scNoRoutes.BuildServiceProvider();
        spNoRoutes.GetService<IBrokerPublisher>().Should().BeNull();

        // 3. ManualOutboxDispatcher with non-DefaultBrokerSelector IBrokerSelector
        var customPub = new StubPublisher();
        int customPubCalls = 0;
        customPub.OnPublish = (_, _, _) => { customPubCalls++; return Task.FromResult(DispatchResult.Ok()); };
        var fallbackPub = new StubPublisher();
        var customSelector = Substitute.For<IBrokerSelector>();
        customSelector.GetPublisher(Arg.Any<OutboxMessage>()).Returns(customPub);
        var scCustom = new ServiceCollection();
        scCustom.AddSingleton<IBrokerSelector>(customSelector);
        using var spCustom = scCustom.BuildServiceProvider();
        var rslv = Substitute.For<IOutboxMessageTypeResolver>();
        rslv.Resolve(Arg.Any<string>()).Returns(typeof(KillItem));
        var manRepo = new StubRepo
        {
            OnFetch = (_, _) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(
                [new(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null)])
        };
        var manCustom = new ManualOutboxDispatcher(spCustom, fallbackPub, rslv);
        (await manCustom.DispatchPendingAsync(manRepo, 5)).Should().Be(1);
        customPubCalls.Should().Be(1);

        // 4. RetryDispatcherInterceptor with FakeTimeProvider delays via TimeProvider (not Task.Delay)
        var fakeClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        int retryCnt = 0;
        var retryTp = new RetryDispatcherInterceptor(
            new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(++retryCnt == 1 ? DispatchResult.FailAndRetry(new InvalidOperationException("tmp")) : DispatchResult.Ok()) },
            new ExponentialBackoffRetryPolicy(TimeSpan.FromSeconds(30), 2, 2.0, TimeSpan.FromSeconds(60)),
            new CircuitBreakerState(5),
            NullLogger<RetryDispatcherInterceptor>.Instance,
            timeProvider: fakeClock);
        var retryTask = retryTp.PublishRawAsync(
            new(Guid.NewGuid(), "t", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null),
            new OutboxMessageMetadata(),
            new DispatchContext(CancellationToken.None, 0)).AsTask();
        await Task.Delay(20);
        retryTask.IsCompleted.Should().BeFalse();
        fakeClock.Advance(TimeSpan.FromSeconds(31));
        (await retryTask).Success.Should().BeTrue();
        retryCnt.Should().Be(2);

        // 5. DefaultErrorSanitizer depth limit at 16 & OutboxCloudEventEnvelope explicit SpecVersion
        Exception deepEx = new InvalidOperationException("lvl20");
        for (int i = 19; i >= 1; i--)
        {
            deepEx = new InvalidOperationException($"lvl{i}", deepEx);
        }
        var sanitizedDeep = new DefaultErrorSanitizer().Sanitize(deepEx);
        sanitizedDeep.Should().Contain("lvl17").And.NotContain("lvl18");

        var envExplicit = new OutboxCloudEventEnvelope { Id = "1", Source = "s", Type = "t", SpecVersion = "1.0" };
        JsonSerializer.Serialize(envExplicit, OutboxCloudEventsJsonSerializerContext.Default.OutboxCloudEventEnvelope)
            .Should().Contain("\"specversion\":\"1.0\"");

        // 6. OutboxChannel: empty activeInFlight renewal tick, default(DispatchResult), and ParseHeadersFast nested/edge tokens
        var headersDict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        OutboxChannel.ParseHeadersFast("{\"obj\":{\"x\":1},\"arr\":[1,2],\"t\":true,\"f\":false,\"n\":null,\"num\":42,\"s\":\"v\"}"u8, headersDict);
        headersDict.Should().ContainKey("t").WhoseValue.Should().Be("true");
        headersDict["f"].Should().Be("false");
        headersDict["num"].Should().Be("42");
        headersDict["s"].Should().Be("v");
        headersDict.Should().NotContainKey("obj").And.NotContainKey("arr").And.NotContainKey("n");
        var truncDict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        Action actTrunc = () => OutboxChannel.ParseHeadersFast("{\"k\":"u8, truncDict);
        actTrunc.Should().Throw<JsonException>();

        var emptyClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var enteredMarkDispatched = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatchGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int emptyRenewCount = 0;
        var emptyRenewRepo = new StubRepo
        {
            OnRenew = (_, _, _) => emptyRenewCount++,
            OnMarkDispatchedAsync = async (_, _) =>
            {
                enteredMarkDispatched.TrySetResult();
                await dispatchGate.Task.ConfigureAwait(false);
            }
        };
        var scEmpty = new ServiceCollection();
        scEmpty.AddSingleton<IOutboxRepository>(emptyRenewRepo);
        using var spEmpty = scEmpty.BuildServiceProvider();
        var emptyChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            new StubPublisher(),
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = true, LeaseRenewalInterval = TimeSpan.FromMilliseconds(50) }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spEmpty.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            emptyClock);
        await emptyChan.WriteAsync(new(Guid.NewGuid(), "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        emptyChan.Complete();
        var emptyTask = emptyChan.ProcessMessagesAsync(CancellationToken.None);
        await enteredMarkDispatched.Task; // guaranteed inside MarkAsDispatchedAsync with activeInFlight.Count == 0!
        emptyClock.Advance(TimeSpan.FromMilliseconds(60));
        await Task.Delay(20);
        emptyRenewCount.Should().Be(0);
        dispatchGate.TrySetResult();
        await emptyTask;

        string? defErr = null;
        var defFailRepo = new StubRepo { OnMarkFailed = (_, e, _, _) => defErr = e };
        var scDef = new ServiceCollection();
        scDef.AddSingleton<IOutboxRepository>(defFailRepo);
        using var spDef = scDef.BuildServiceProvider();
        var defChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            new StubPublisher { OnPublish = (_, _, _) => Task.FromResult(default(DispatchResult)) },
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spDef.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            TimeProvider.System);
        await defChan.WriteAsync(new(Guid.NewGuid(), "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        defChan.Complete();
        await defChan.ProcessMessagesAsync(CancellationToken.None);
        defErr.Should().Contain("default(DispatchResult)");

        // 7. OutboxDispatcherBackgroundService restart resets _startedTcs and logs Starting/Stopped
        var bgLogger = new RecordingLogger<OutboxDispatcherBackgroundService>();
        var scBg = new ServiceCollection();
        scBg.AddSingleton<IOutboxRepository>(new StubRepo());
        using var spBg = scBg.BuildServiceProvider();
        var bgChan = new OutboxChannel(NullLogger<OutboxChannel>.Instance, new StubPublisher(), Options.Create(new OutboxDispatcherOptions()), Options.Create(new OutboxRuntimeOptions()), new OutboxMetrics(), spBg.GetRequiredService<IServiceScopeFactory>(), new DefaultErrorSanitizer(), TimeProvider.System);
        var bgPoller = new AdaptivePoller(spBg, bgChan, Options.Create(new OutboxDispatcherOptions { PollingInterval = TimeSpan.FromMilliseconds(5) }), NullLogger<AdaptivePoller>.Instance, new OutboxMetrics(), TimeProvider.System);
        using var bgSvc = new OutboxDispatcherBackgroundService(bgLogger, bgPoller, bgChan, Options.Create(new OutboxDispatcherOptions()), TimeProvider.System);
        await bgSvc.StartAsync(CancellationToken.None);
        (await bgSvc.WaitForRunningAsync()).Should().BeTrue();
        await bgSvc.StopAsync(CancellationToken.None);
        await bgSvc.StartAsync(CancellationToken.None);
        (await bgSvc.WaitForRunningAsync()).Should().BeTrue();
        await bgSvc.StopAsync(CancellationToken.None);
        bgLogger.Entries.Should().Contain(e => e.Message.Contains("starting", StringComparison.OrdinalIgnoreCase));
        bgLogger.Entries.Should().Contain(e => e.Message.Contains("stopped", StringComparison.OrdinalIgnoreCase));
        bgLogger.Entries.Count.Should().BeGreaterThanOrEqualTo(4);

        // 8. DefaultOutbox huge header (>65536 bytes) cleanup path + exact boundary OutboxHeadersTooLargeException
        var bigRslv = Substitute.For<IOutboxMessageTypeResolver>();
        bigRslv.TryGetAlias(typeof(KillItem), out Arg.Any<string?>()).Returns(c => { c[1] = "kill.item"; return true; });
        var bigStored = new List<OutboxMessage>();
        var bigOutbox = new DefaultOutbox(
            new StubRepo { OnInsert = m => bigStored.Add(m) },
            new StubSerializer((_, b) => b.Write("{}"u8)),
            bigRslv,
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            TimeProvider.System);
        await bigOutbox.StoreAsync(
            new KillItem("big"),
            new SimpleTx(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("big", new string('a', 64_000)) }),
            null);
        bigStored.Should().HaveCount(1);

        await Assert.ThrowsAsync<OutboxHeadersTooLargeException>(() => bigOutbox.StoreAsync(
            new KillItem("too-big"),
            new SimpleTx(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("big", new string('a', 70_000)) }),
            null).AsTask());

        // Follow-up StoreAsync after OutboxHeadersTooLargeException proves [ThreadStatic] t_headerBufferWriter was cleaned up (L416, L417)
        await bigOutbox.StoreAsync(
            new KillItem("after-err"),
            new SimpleTx(),
            new OutboxMessageMetadata(null, null, null, new MetadataEntry[] { new("ok", "1") }),
            null);
        bigStored.Should().HaveCount(2);

        // 9. ScopedOutboxCollector null DbConnection / DbTransaction (L78, L79), DI null & standalone AddOutboxDispatcher (L47, L138),
        //    OutboxMessageBuilder.WithCompanyId null & key check (L210, L212), OutboxChannel OCE rethrow when cancelled (L406), BackgroundService stopped log (L160)
        var collector = new ScopedOutboxCollector(
            new StubRepo(),
            new StubSerializer((_, b) => b.Write("{}"u8)),
            bigRslv,
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics());
        var fakeConn = new FakeDbConnectionStub();
        using var fakeTx = fakeConn.BeginTransaction();
        await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync((DbConnection)null!, fakeTx).AsTask());
        await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync(fakeConn, (DbTransaction)null!).AsTask());

        Action nullDi = () => ((IServiceCollection)null!).AddOutbox(_ => { });
        nullDi.Should().Throw<ArgumentNullException>();
        var scStandalone = new ServiceCollection();
        scStandalone.AddLogging();
        scStandalone.AddOutboxDispatcher();
        using var spStandalone = scStandalone.BuildServiceProvider();
        spStandalone.GetService<IOutboxDispatchContextAccessor>().Should().NotBeNull();

        Action nullCompId = () => bigOutbox.Publish(new KillItem("c")).WithCompanyId(null!);
        nullCompId.Should().Throw<ArgumentNullException>();
        await bigOutbox.Publish(new KillItem("c2")).WithCompanyId("comp-z").WithTransaction(new SimpleTx()).StoreAsync();
        Encoding.UTF8.GetString(bigStored[^1].Headers.Span).Should().Contain("\"x-company-id\":\"comp-z\"").And.NotContain("\"\":\"comp-z\"");

        using var oceCts = new CancellationTokenSource();
        int oceFailedCalls = 0;
        var scOce = new ServiceCollection();
        scOce.AddSingleton<IOutboxRepository>(new StubRepo { OnMarkFailed = (_, _, _, _) => oceFailedCalls++ });
        using var spOce = scOce.BuildServiceProvider();
        var oceChan = new OutboxChannel(
            NullLogger<OutboxChannel>.Instance,
            new StubPublisher { OnPublish = (_, _, _) => { oceCts.Cancel(); throw new OperationCanceledException(oceCts.Token); } },
            Options.Create(new OutboxDispatcherOptions { EnableAutoLeaseRenewal = false }),
            Options.Create(new OutboxRuntimeOptions()),
            new OutboxMetrics(),
            spOce.GetRequiredService<IServiceScopeFactory>(),
            new DefaultErrorSanitizer(),
            TimeProvider.System);
        await oceChan.WriteAsync(new(Guid.NewGuid(), "ok", "{}"u8.ToArray(), null, null, "{}"u8.ToArray(), DateTimeOffset.UtcNow, null, null, OutboxMessageStatus.Pending, 0, null), CancellationToken.None);
        oceChan.Complete();
        await oceChan.ProcessMessagesAsync(oceCts.Token);
        oceFailedCalls.Should().Be(0);

        bgLogger.Entries.Should().Contain(e => e.Message.Contains("dispatcher stopped", StringComparison.OrdinalIgnoreCase));

        // 10. AmbientOutboxTransactionContextAccessor DbConnection/DbTransaction null guards, DefaultErrorSanitizer depth>=16 cap, CircuitBreaker HalfOpen failure reset
        var txAccGuard = new AmbientOutboxTransactionContextAccessor();
        Assert.Throws<ArgumentNullException>(() => txAccGuard.BeginScope((DbConnection)null!, fakeTx)).StackTrace.Should().NotContain("DbOutboxTransactionContext");
        Assert.Throws<ArgumentNullException>(() => txAccGuard.BeginScope(fakeConn, (DbTransaction)null!)).StackTrace.Should().NotContain("DbOutboxTransactionContext");

        (await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync((DbConnection)null!, fakeTx).AsTask()))
            .StackTrace.Should().NotContain("DbOutboxTransactionContext");
        (await Assert.ThrowsAsync<ArgumentNullException>(() => collector.FlushBeforeCommitAsync(fakeConn, (DbTransaction)null!).AsTask()))
            .StackTrace.Should().NotContain("DbOutboxTransactionContext");

        Assert.Throws<ArgumentNullException>(() => new OutboxOptions(new ServiceCollection()).UseBroker((IBrokerPublisher)null!))
            .ParamName.Should().Be("publisher");
        Assert.Throws<ArgumentNullException>(() => ((IServiceCollection)null!).AddOutbox(_ => { }))
            .StackTrace.Should().Contain(nameof(OutboxServiceCollectionExtensions));
        Assert.Throws<InvalidOperationException>(() => OutboxCloudEventExtensions.DeserializeCloudEventEnvelope("null"u8))
            .Message.Should().Be("CloudEvent JSON payload deserialized to null.");
        Assert.Throws<ArgumentNullException>(() => bigStored[^1].WriteCloudEventJson(null!))
            .StackTrace.Should().Contain(nameof(OutboxCloudEventExtensions.WriteCloudEventJson));

        var errSanCap = new DefaultErrorSanitizer();
        errSanCap.Sanitize(new AggregateException(string.Empty, Array.Empty<Exception>())).Should().BeEmpty();
        Exception deepExChain = new InvalidOperationException("lvl-18");
        for (int d = 17; d >= 0; d--)
        {
            deepExChain = new InvalidOperationException($"lvl-{d}", deepExChain);
        }
        var sanitizedDeepChain = errSanCap.Sanitize(deepExChain);
        sanitizedDeepChain.Should().Contain("lvl-16").And.NotContain("lvl-17");

        var cbClock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var cb = new CircuitBreakerState(failureThreshold: 1, openDuration: TimeSpan.FromSeconds(10), cbClock);
        cb.RecordFailure();
        cb.AllowRequest().Should().BeFalse();
        cbClock.Advance(TimeSpan.FromSeconds(11));
        cb.AllowRequest().Should().BeTrue();   // HalfOpen probe in flight
        cb.AllowRequest().Should().BeFalse();  // 2nd concurrent probe blocked
        cb.RecordFailure();                    // Re-opens and resets _halfOpenProbeInFlight = false
        cbClock.Advance(TimeSpan.FromSeconds(11));
        cb.AllowRequest().Should().BeTrue();   // Would return false if _halfOpenProbeInFlight was mutated to true!
    }
}
