// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Diagnostics;

namespace Sample.OrderService.Infrastructure.Customization;

public sealed class CustomErrorSanitizer : IErrorSanitizer
{
    private readonly DefaultErrorSanitizer _inner = new();

    public string Sanitize(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (exception.Message.Contains("Password=", StringComparison.OrdinalIgnoreCase))
        {
            return "A database error occurred (details redacted for security).";
        }

        return _inner.Sanitize(exception);
    }

    public string Sanitize(string text) => _inner.Sanitize(text);
}
