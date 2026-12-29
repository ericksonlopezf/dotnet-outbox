// Copyright © Erickson Lopez. MIT License.
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace EricksonLopez.Outbox.Serialization;

/// <summary>
/// Provides a source-generated <see cref="JsonSerializerContext"/> supporting zero-reflection Native AOT serialization
/// for <see cref="OutboxCloudEventEnvelope"/> payloads per ADR-063.
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    WriteIndented = false)]
[JsonSerializable(typeof(OutboxCloudEventEnvelope))]
[JsonSerializable(typeof(JsonElement))]
[JsonSerializable(typeof(Dictionary<string, JsonElement>))]
public sealed partial class OutboxCloudEventsJsonSerializerContext : JsonSerializerContext
{
}
