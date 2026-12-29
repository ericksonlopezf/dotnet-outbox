// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Outbox.Diagnostics;


/// <summary>
/// Defines a contract for sanitizing exceptions and text payloads before they are logged or persisted to the database,
/// masking sensitive data such as credentials, connection strings, or PII.
/// </summary>
public interface IErrorSanitizer
{
    /// <summary>
    /// Sanitizes the given exception into a safe string representation.
    /// </summary>
    /// <param name="exception">The exception to sanitize.</param>
    /// <returns>A sanitized string representation of the error.</returns>
    string Sanitize(Exception exception);

    /// <summary>
    /// Sanitizes sensitive patterns from raw text or JSON payloads.
    /// </summary>
    /// <param name="text">The raw text or JSON payload to sanitize.</param>
    /// <returns>A sanitized string with sensitive patterns redacted.</returns>
    string Sanitize(string text) => text;
}



