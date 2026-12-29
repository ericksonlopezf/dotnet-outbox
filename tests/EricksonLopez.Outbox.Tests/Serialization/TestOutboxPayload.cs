// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox.Tests.Serialization;

public sealed record TestOutboxPayload(
    Guid EventId,
    string EventName,
    decimal Amount,
    DateTimeOffset OccurredOnUtc);
