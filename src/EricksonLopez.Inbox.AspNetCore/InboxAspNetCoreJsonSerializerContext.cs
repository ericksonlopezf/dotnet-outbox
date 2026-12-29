// Copyright © Erickson Lopez. MIT License.
using System.Text.Json.Serialization;

namespace EricksonLopez.Inbox.AspNetCore;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(InboxEndpointErrorResponse))]
internal sealed partial class InboxAspNetCoreJsonSerializerContext : JsonSerializerContext
{
}
