// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Inbox;

/// <summary>
/// Marks a consumer class as intentionally idempotent, suppressing analyzer warnings regarding missing inbox attributes.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class IdempotentConsumerAttribute : Attribute
{
}
