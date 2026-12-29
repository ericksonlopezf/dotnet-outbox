// Copyright © Erickson Lopez. MIT License.
using System;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Infrastructure;
public sealed class RequiresEnvironmentVariableFactAttribute : FactAttribute
{
    public RequiresEnvironmentVariableFactAttribute(string environmentVariable)
    {
        var value = Environment.GetEnvironmentVariable(environmentVariable);
        if (string.IsNullOrWhiteSpace(value))
        {
            Skip = $"Test skipped because environment variable '{environmentVariable}' is not set.";
        }
    }
}



