// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Text;
using EricksonLopez.Outbox.Diagnostics;

namespace EricksonLopez.Outbox.OpenTelemetry;

/// <summary>
/// Propagates W3C TraceContext (<c>traceparent</c>, <c>tracestate</c>) and <c>baggage</c> headers across asynchronous
/// Outbox storage and consumer boundaries while returning caller-owned <see cref="Activity"/> spans so spans are stopped
/// and disposed deterministically without memory or <see cref="Activity.Current"/> leaks.
/// </summary>
public static class OutboxW3CTracePropagator
{
    /// <summary>Specifies the canonical W3C <c>traceparent</c> header key.</summary>
    public const string TraceParentHeader = "traceparent";

    /// <summary>Specifies the canonical W3C <c>tracestate</c> header key.</summary>
    public const string TraceStateHeader = "tracestate";

    /// <summary>Specifies the canonical W3C <c>baggage</c> header key.</summary>
    public const string BaggageHeader = "baggage";

    /// <summary>
    /// Injects the ambient <see cref="Activity.Current"/> W3C <c>traceparent</c>, <c>tracestate</c>, and <c>baggage</c>
    /// values into <paramref name="headers"/> when a W3C activity is active.
    /// </summary>
    /// <param name="headers">Mutable message header dictionary.</param>
    /// <param name="activity">Optional explicit activity; defaults to <see cref="Activity.Current"/>.</param>
    /// <exception cref="ArgumentNullException"><paramref name="headers"/> is <see langword="null"/>.</exception>
    public static void InjectTraceHeaders(IDictionary<string, string> headers, Activity? activity = null)
    {
        ArgumentNullException.ThrowIfNull(headers);

        var source = activity ?? Activity.Current;
        if (source is null || source.IdFormat != ActivityIdFormat.W3C || string.IsNullOrEmpty(source.Id))
        {
            return;
        }

        headers[TraceParentHeader] = source.Id;

        if (!string.IsNullOrWhiteSpace(source.TraceStateString))
        {
            headers[TraceStateHeader] = source.TraceStateString;
        }

        var baggageFormatted = FormatBaggage(source.Baggage);
        if (!string.IsNullOrEmpty(baggageFormatted))
        {
            headers[BaggageHeader] = baggageFormatted;
        }
    }

    /// <summary>
    /// Attempts to parse a W3C <see cref="ActivityContext"/> and optional baggage items from <paramref name="headers"/>.
    /// </summary>
    /// <param name="headers">Read-only message header dictionary.</param>
    /// <param name="parentContext">When successful, receives the parsed <see cref="ActivityContext"/>.</param>
    /// <param name="baggage">Receives any parsed W3C baggage key-value pairs.</param>
    /// <returns><see langword="true"/> when a valid <c>traceparent</c> header was parsed; otherwise, <see langword="false"/>.</returns>
    public static bool TryExtractTraceContext(
        IReadOnlyDictionary<string, string>? headers,
        out ActivityContext parentContext,
        out IReadOnlyList<KeyValuePair<string, string?>> baggage)
    {
        parentContext = default;
        baggage = Array.Empty<KeyValuePair<string, string?>>();

        if (headers is null || headers.Count == 0)
        {
            return false;
        }

        if (!TryGetHeaderIgnoreCase(headers, TraceParentHeader, out var traceParent))
        {
            return false;
        }

        _ = TryGetHeaderIgnoreCase(headers, TraceStateHeader, out var traceState);
        if (!ActivityContext.TryParse(traceParent, traceState, isRemote: true, out parentContext))
        {
            return false;
        }

        if (TryGetHeaderIgnoreCase(headers, BaggageHeader, out var rawBaggage) && !string.IsNullOrWhiteSpace(rawBaggage))
        {
            baggage = ParseBaggage(rawBaggage);
        }

        return true;
    }

    /// <summary>
    /// Starts a caller-owned <see cref="ActivityKind.Consumer"/> span linked to the W3C trace headers in <paramref name="headers"/>.
    /// </summary>
    /// <remarks>
    /// Callers must wrap the returned <see cref="Activity"/> in a <see langword="using"/> statement so <see cref="Activity.Dispose()"/> stops the span cleanly.
    /// </remarks>
    /// <param name="messageType">Destination or event type name.</param>
    /// <param name="messageId">Unique outbox or inbox message identifier.</param>
    /// <param name="headers">Optional serialized message headers containing <c>traceparent</c>.</param>
    /// <param name="correlationId">Optional conversation correlation identifier.</param>
    /// <param name="brokerSystemName">Broker system name (defaults to <c>"outbox"</c>).</param>
    /// <returns>A started <see cref="Activity"/> owned by the caller, or <see langword="null"/> when no listener is sampling.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="messageType"/> or <paramref name="messageId"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="messageType"/> or <paramref name="messageId"/> is empty or consists only of white-space characters.</exception>
    public static Activity? StartConsumerActivity(
        string messageType,
        string messageId,
        IReadOnlyDictionary<string, string>? headers = null,
        string? correlationId = null,
        string? brokerSystemName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);

        _ = TryExtractTraceContext(headers, out var parentContext, out var baggageItems);
        var activity = OutboxActivitySource.Source.StartActivity("Outbox.Process", ActivityKind.Consumer, parentContext);

        if (activity is null)
        {
            return null;
        }

        activity.SetTag("messaging.system", brokerSystemName ?? OutboxActivitySource.OutboxSystemName);
        activity.SetTag("messaging.operation.name", "process");
        activity.SetTag("messaging.operation.type", "process");
        activity.SetTag("messaging.destination.name", messageType);
        activity.SetTag("messaging.message.id", messageId);

        if (!string.IsNullOrEmpty(correlationId))
        {
            activity.SetTag("messaging.message.conversation_id", correlationId);
        }

        for (var i = 0; i < baggageItems.Count; i++)
        {
            activity.SetBaggage(baggageItems[i].Key, baggageItems[i].Value);
        }

        return activity;
    }

    private static bool TryGetHeaderIgnoreCase(
        IReadOnlyDictionary<string, string> headers,
        string targetKey,
        out string? value)
    {
        if (headers.TryGetValue(targetKey, out value))
        {
            return true;
        }

        foreach (var kvp in headers)
        {
            if (string.Equals(kvp.Key, targetKey, StringComparison.OrdinalIgnoreCase))
            {
                value = kvp.Value;
                return true;
            }
        }

        value = null;
        return false;
    }

    private static string FormatBaggage(IEnumerable<KeyValuePair<string, string?>> baggage)
    {
        List<string>? pairs = null;
        foreach (var kv in baggage)
        {
            if (string.IsNullOrWhiteSpace(kv.Key))
            {
                continue;
            }

            pairs ??= new List<string>(4);
            var encodedKey = Uri.EscapeDataString(kv.Key.Trim());
            var encodedVal = kv.Value is null ? string.Empty : Uri.EscapeDataString(kv.Value);
            pairs.Add($"{encodedKey}={encodedVal}");
        }

        return pairs is null ? string.Empty : string.Join(",", pairs);
    }

    private static List<KeyValuePair<string, string?>> ParseBaggage(string rawBaggage)
    {
        var segments = rawBaggage.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var list = new List<KeyValuePair<string, string?>>(segments.Length);
        for (var i = 0; i < segments.Length; i++)
        {
            var seg = segments[i];
            var semi = seg.IndexOf(';');
            if (semi >= 0)
            {
                seg = seg[..semi];
            }

            var eq = seg.IndexOf('=');
            if (eq <= 0)
            {
                continue;
            }

            var key = SafeUnescapeBaggageComponent(seg[..eq].Trim());
            var val = SafeUnescapeBaggageComponent(seg[(eq + 1)..].Trim());
            if (!string.IsNullOrEmpty(key))
            {
                list.Add(new KeyValuePair<string, string?>(key, val));
            }
        }

        return list;
    }

    private static string SafeUnescapeBaggageComponent(string input)
    {
        if (!input.Contains('%', StringComparison.Ordinal))
        {
            return input;
        }

        var sb = new StringBuilder(input.Length);
        byte[]? byteBuffer = null;
        int iPos = 0;
        while (iPos < input.Length)
        {
            if (input[iPos] == '%' && iPos + 2 < input.Length && TryParseHexByte(input[iPos + 1], input[iPos + 2], out _))
            {
                byteBuffer ??= new byte[input.Length / 3];
                int byteCount = 0;
                while (iPos + 2 < input.Length && input[iPos] == '%' && TryParseHexByte(input[iPos + 1], input[iPos + 2], out byte decodedByte))
                {
                    byteBuffer[byteCount++] = decodedByte;
                    iPos += 3;
                }

                sb.Append(Encoding.UTF8.GetString(byteBuffer, 0, byteCount));
            }
            else
            {
                sb.Append(input[iPos]);
                iPos++;
            }
        }

        return sb.ToString();
    }

    private static bool TryParseHexByte(char hi, char lo, out byte result)
    {
        int highNibble = HexCharToValue(hi);
        int lowNibble = HexCharToValue(lo);
        if (highNibble < 0 || lowNibble < 0)
        {
            result = 0;
            return false;
        }

        result = (byte)((highNibble << 4) | lowNibble);
        return true;
    }

    private static int HexCharToValue(char c) =>
        c switch
        {
            >= '0' and <= '9' => c - '0',
            >= 'a' and <= 'f' => c - 'a' + 10,
            >= 'A' and <= 'F' => c - 'A' + 10,
            _ => -1
        };
}
