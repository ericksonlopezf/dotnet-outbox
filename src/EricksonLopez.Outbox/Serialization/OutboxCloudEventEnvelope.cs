// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace EricksonLopez.Outbox.Serialization;

/// <summary>
/// Represents a Native AOT-compatible CNCF CloudEvents v1.0 JSON envelope for <see cref="OutboxMessage"/> payloads per ADR-063.
/// </summary>
public sealed record OutboxCloudEventEnvelope
{
    private readonly string _specVersion = "1.0";

    /// <summary>
    /// Gets or initializes the CloudEvents specification version. Must equal <c>"1.0"</c>.
    /// </summary>
    /// <exception cref="JsonException">An unsupported CloudEvents <c>specversion</c> is supplied during deserialization.</exception>
    [JsonPropertyName("specversion")]
    public string SpecVersion
    {
        get => _specVersion;
        init
        {
            if (!string.Equals(value, "1.0", StringComparison.Ordinal))
            {
                throw new JsonException($"Unsupported CloudEvents specversion '{value}'. Only '1.0' is supported.");
            }

            _specVersion = "1.0";
        }
    }

    /// <summary>
    /// Gets the unique identifier for the event.
    /// </summary>
    [JsonPropertyName("id")]
    public required string Id { get; init; }

    /// <summary>
    /// Gets the context in which the event happened (RFC 3986 URI-reference).
    /// </summary>
    [JsonPropertyName("source")]
    public required string Source { get; init; }

    /// <summary>
    /// Gets the type of event related to the originating occurrence.
    /// </summary>
    [JsonPropertyName("type")]
    public required string Type { get; init; }

    /// <summary>
    /// Gets the optional subject of the event in the context of the event producer.
    /// </summary>
    [JsonPropertyName("subject")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Subject { get; init; }

    /// <summary>
    /// Gets the UTC timestamp of when the occurrence happened.
    /// </summary>
    [JsonPropertyName("time")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTimeOffset? Time { get; init; }

    /// <summary>
    /// Gets the MIME content type of the event payload.
    /// </summary>
    [JsonPropertyName("datacontenttype")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? DataContentType { get; init; }

    /// <summary>
    /// Gets the optional URI identifying the schema that <see cref="Data"/> adheres to.
    /// </summary>
    [JsonPropertyName("dataschema")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? DataSchema { get; init; }

    /// <summary>
    /// Gets the JSON event payload when <see cref="DataContentType"/> represents JSON.
    /// </summary>
    [JsonPropertyName("data")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public JsonElement? Data { get; init; }

    /// <summary>
    /// Gets the optional base64-encoded binary payload per CloudEvents v1.0 JSON format (<c>data_base64</c>).
    /// </summary>
    [SuppressMessage("Performance", "CA1819:Properties should not return arrays", Justification = "System.Text.Json base64 byte[] contract for CloudEvents data_base64.")]
    [JsonPropertyName("data_base64")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public byte[]? DataBase64 { get; init; }

    /// <summary>
    /// Gets the correlation identifier extension attribute.
    /// </summary>
    [JsonPropertyName("correlationid")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? CorrelationId { get; init; }

    /// <summary>
    /// Gets the causation identifier extension attribute.
    /// </summary>
    [JsonPropertyName("causationid")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? CausationId { get; init; }

    /// <summary>
    /// Gets the tenant identifier extension attribute.
    /// </summary>
    [JsonPropertyName("tenantid")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TenantId { get; init; }

    /// <summary>
    /// Gets the company identifier extension attribute.
    /// </summary>
    [JsonPropertyName("companyid")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? CompanyId { get; init; }

    /// <summary>
    /// Gets any additional CloudEvents extension attributes.
    /// </summary>
    [SuppressMessage("Usage", "CA2227:Collection properties should be read only", Justification = "Required by System.Text.Json [JsonExtensionData] deserialization.")]
    [JsonExtensionData]
    public Dictionary<string, JsonElement>? ExtensionAttributes { get; set; }
}
