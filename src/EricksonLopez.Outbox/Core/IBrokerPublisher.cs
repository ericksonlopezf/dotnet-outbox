// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Outbox;

/// <summary>
/// Defines a broker-agnostic contract for publishing messages to a message broker.
/// </summary>
/// <remarks>
/// <para>
/// All broker adapters implement this contract.
/// </para>
/// <para>
/// Design rationale: the generic overloads are intended for strongly-typed publishing at the application boundary,
/// whereas the raw overload is used by the dispatcher, operating on already-serialized <see cref="OutboxMessage"/>
/// without needing to reconstruct generics at dispatch time, preserving NativeAOT compatibility.
/// </para>
/// <para>
/// Dispatcher usage: the core dispatcher exclusively uses <see cref="PublishRawAsync"/> (per-message path).
/// <see cref="ITypedBrokerPublisher.PublishBatchAsync{T}"/> is provided for use in application code
/// (for example, event fanning-out within a single transaction).
/// </para>
/// </remarks>
public interface IBrokerPublisher
{
    /// <summary>
    /// Publishes a raw serialized outbox message as-is.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Used by the dispatcher which works with pre-serialized payloads, avoiding
    /// runtime generics and reflection for NativeAOT compatibility.
    /// </para>
    /// <para>
    /// <see cref="DispatchResult"/> contract for implementers:
    /// </para>
    /// <list type="table">
    ///   <listheader>
    ///     <term>Scenario</term>
    ///     <term>Return value</term>
    ///   </listheader>
    ///   <item>
    ///     <term>Message published successfully</term>
    ///     <term><c>DispatchResult.Ok()</c></term>
    ///   </item>
    ///   <item>
    ///     <term>Transient or recoverable failure (network timeout, broker unreachable, rate-limited)</term>
    ///     <term><c>DispatchResult.FailAndRetry(exception)</c></term>
    ///   </item>
    ///   <item>
    ///     <term>Fatal or unrecoverable failure (schema mismatch, serialization error, message too large for broker, authorization denied)</term>
    ///     <term><c>DispatchResult.FailFatal(exception)</c></term>
    ///   </item>
    /// </list>
    /// <para>
    /// Do not throw exceptions here. Thrown exceptions are treated as fatal failures by the dispatcher
    /// (equivalent to <c>DispatchResult.FailFatal</c>). Always catch broker exceptions and map them to
    /// the appropriate <see cref="DispatchResult"/>.
    /// </para>
    /// <para>
    /// Do not return <c>default(DispatchResult)</c>. The default value of the struct
    /// (<c>Success=false, ShouldRetry=false, Error=null</c>) is an invalid state that will
    /// cause the dispatcher to dead-letter the message with no error context.
    /// Always use one of the factory methods: <c>DispatchResult.Ok()</c>,
    /// <c>DispatchResult.FailAndRetry(ex)</c>, or <c>DispatchResult.FailFatal(ex)</c>.
    /// </para>
    /// <para>
    /// The dispatcher wraps calls to the publisher with a retry interceptor,
    /// which automatically retries <c>FailAndRetry</c> results with exponential backoff.
    /// Returning <c>FailFatal</c> bypasses retry and dead-letters the message immediately.
    /// </para>
    /// </remarks>
    /// <param name="message">The raw outbox message to publish.</param>
    /// <param name="metadata">The metadata associated with the message.</param>
    /// <param name="context">The context governing the dispatch operation, including cancellation tokens.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) dispatch operation.
    /// The result contains the <see cref="DispatchResult"/>.
    /// </returns>
    ValueTask<DispatchResult> PublishRawAsync(
        OutboxMessage message,
        OutboxMessageMetadata metadata,
        DispatchContext context);

    /// <summary>
    /// Gets the OpenTelemetry <c>messaging.system</c> attribute value for this broker implementation.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The outbox dispatcher reads this value to set the <c>messaging.system</c> tag on the dispatch
    /// <see cref="System.Diagnostics.Activity"/>, conforming to the OpenTelemetry Messaging Semantic
    /// Conventions (v1.26+).
    /// </para>
    /// <para>
    /// Override this property in broker publisher implementations to return the canonical OpenTelemetry system name:
    /// </para>
    /// <list type="table">
    ///   <listheader><term>Broker</term><term>Return value</term></listheader>
    ///   <item><term>RabbitMQ</term><term><c>"rabbitmq"</c></term></item>
    ///   <item><term>Apache Kafka</term><term><c>"kafka"</c></term></item>
    ///   <item><term>Azure Service Bus</term><term><c>"azure_service_bus"</c></term></item>
    ///   <item><term>Amazon SQS</term><term><c>"aws_sqs"</c></term></item>
    ///   <item><term>Google Pub/Sub</term><term><c>"gcp_pubsub"</c></term></item>
    ///   <item><term>NATS</term><term><c>"nats"</c></term></item>
    ///   <item><term>Redis Streams</term><term><c>"redis"</c></term></item>
    /// </list>
    /// <para>
    /// The default implementation returns <c>"outbox"</c> as a fallback sentinel value.
    /// The dispatcher applies this value automatically so broker publishers do not need to
    /// call <c>Activity.Current?.SetTag("messaging.system", ...)</c> manually.
    /// </para>
    /// </remarks>
    string BrokerSystemName => Diagnostics.OutboxActivitySource.OutboxSystemName;
}





