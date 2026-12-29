// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;

namespace EricksonLopez.Outbox.Diagnostics;

/// <summary>
/// Provides the default implementation of <see cref="IErrorSanitizer"/> that strips known
/// sensitive patterns (passwords, connection strings, SAS signatures, URI credentials, bearer/basic tokens) from exception messages.
/// </summary>
public sealed partial class DefaultErrorSanitizer : IErrorSanitizer
{
    [GeneratedRegex(
        @"(?i)(\bsig\s*=\s*)[^&\s;""']+",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex AzureSasSignatureRegex();

    [GeneratedRegex(
        @"(?i)\b(password|pwd|secret|token|api[_-]?key|SharedAccessKey|AccountKey|AccessKey|aws_secret_access_key)\s*=\s*(?:""(?:""""|[^""])*""|'(?:''|[^'])*'|[^;&,\r\n]+)",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex ConnectionStringSecretRegex();

    [GeneratedRegex(
        @"(?i)\bbearer\s+(?:token\s+)?[A-Za-z0-9\-._~+/]+=*",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex BearerTokenRegex();

    [GeneratedRegex(
        @"(?:(?i:authorization\s*[:=]\s*basic\s+)[A-Za-z0-9+/=]+|\b(?i:basic)\s+(?=[A-Za-z0-9+/=]*[A-Z0-9+/=])[A-Za-z0-9+/]{4,}={0,2})",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex BasicAuthRegex();

    [GeneratedRegex(
        @"(?i)([a-zA-Z][a-zA-Z0-9+\-.]*://[^:@/\s]*:)[^@/\s]+(@[^\s@/]+)",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex UriSecretRegex();

    [GeneratedRegex(
        @"""(?i)(password|pwd|secret|token|api[_-]?key|apiKey|accessKey|clientSecret|client_secret|cardNumber|card_number|creditCard|credit_card|cvv|ssn)""\s*:\s*""(?:\\.|[^""\\])*""",
        RegexOptions.CultureInvariant,
        matchTimeoutMilliseconds: 1000)]
    private static partial Regex JsonStringFieldRegex();

    /// <inheritdoc/>
    public string Sanitize(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return SanitizeException(exception, depth: 0);
    }

    /// <inheritdoc/>
    public string Sanitize(string text) => SanitizeString(text);

    private static string SanitizeException(Exception exception, int depth)
    {
        var message = SanitizeString(exception.Message);
        if (depth >= 16)
        {
            return message;
        }

        if (exception is AggregateException aggregateException && aggregateException.InnerExceptions.Count > 0)
        {
            var parts = new List<string>(aggregateException.InnerExceptions.Count + 1);
            if (!string.IsNullOrEmpty(message))
            {
                parts.Add(message);
            }

            for (int i = 0; i < aggregateException.InnerExceptions.Count; i++)
            {
                var innerMsg = SanitizeException(aggregateException.InnerExceptions[i], depth + 1);
                if (!string.IsNullOrEmpty(innerMsg) && !message.Contains(innerMsg, StringComparison.Ordinal))
                {
                    parts.Add(innerMsg);
                }
            }

            return string.Join(" ---> ", parts);
        }

        if (exception.InnerException != null)
        {
            var innerMessage = SanitizeException(exception.InnerException, depth + 1);
            if (!string.IsNullOrEmpty(innerMessage))
            {
                message = string.IsNullOrEmpty(message) ? innerMessage : $"{message} ---> {innerMessage}";
            }
        }

        return message;
    }

    private static string SanitizeString(string text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return string.Empty;
        }

        try
        {
            text = AzureSasSignatureRegex().Replace(text, "$1***REDACTED***");
            text = ConnectionStringSecretRegex().Replace(text, "$1=***REDACTED***");
            text = BearerTokenRegex().Replace(text, "Bearer ***REDACTED***");
            text = BasicAuthRegex().Replace(text, "Basic ***REDACTED***");
            text = UriSecretRegex().Replace(text, "$1***REDACTED***$2");
            text = JsonStringFieldRegex().Replace(text, "\"$1\":\"***REDACTED***\"");
            return text;
        }
        catch (RegexMatchTimeoutException)
        {
            return "[Error message redacted due to sanitization timeout]";
        }
    }
}



