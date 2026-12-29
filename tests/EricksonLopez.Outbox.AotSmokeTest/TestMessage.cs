// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Contracts;

namespace EricksonLopez.Outbox.AotSmokeTest;

[OutboxMessage("test.message.v1")]
public sealed class TestMessage
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string Payload { get; set; } = string.Empty;
}
