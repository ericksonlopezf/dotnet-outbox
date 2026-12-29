// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace EricksonLopez.Outbox.SourceGenerators;

/// <summary>
/// Provides a source generator that scans for types annotated with <c>EricksonLopez.Outbox.Contracts.OutboxMessageAttribute</c>
/// and generates an optimized type resolver and registration extensions.
/// </summary>
/// <remarks>
/// Emits <c>OutboxRegistrationExtensions.g.cs</c> and a template <c>OutboxJsonContext.g.cs</c>, and reports
/// diagnostics <c>OUTBOXSG001</c> (duplicate alias), <c>OUTBOXSG002</c> (invalid generic, static, or inaccessible message type),
/// and <c>OUTBOXSG003</c> (no message types discovered when the attribute is present).
/// </remarks>
[Generator]
public sealed class OutboxTypeMappingGenerator : IIncrementalGenerator
{
    private const string OutboxMessageAttr = "EricksonLopez.Outbox.Contracts.OutboxMessageAttribute";

    private static readonly DiagnosticDescriptor DuplicateAliasDiagnostic = new(
        id: "OUTBOXSG001",
        title: "Duplicate Outbox Message Alias",
        messageFormat: "The alias '{0}' is already used by type '{1}'. Aliases must be unique.",
        category: "Design",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outboxsg001");

    private static readonly DiagnosticDescriptor GenericTypeDiagnostic = new(
        id: "OUTBOXSG002",
        title: "Invalid Outbox Message Type",
        messageFormat: "The type '{0}' is a generic type and cannot be used as an outbox message directly. Use non-generic types for messages.",
        category: "Design",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outboxsg002");

    private static readonly DiagnosticDescriptor NoMessageTypesDiagnostic = new(
        id: "OUTBOXSG003",
        title: "No Outbox Message Types Found",
        messageFormat: "No types decorated with [OutboxMessage] were found in this assembly. "
            + "The source-generated IOutboxMessageTypeResolver will not be able to resolve any message types, "
            + "which will cause runtime failures when IOutbox.StoreAsync<T>() is called with any type T. "
            + "To fix: annotate at least one message type with [OutboxMessage(\"your.alias\")]. "
            + "To suppress: call options.UseTypeResolver() for manual registration, or add <NoWarn>OUTBOXSG003</NoWarn> if this assembly intentionally has no outbox messages. "
            + "To escalate to an error: add 'dotnet_diagnostic.OUTBOXSG003.severity = error' to .editorconfig.",
        category: "Design",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outboxsg003");

    /// <summary>
    /// Initializes a new instance of the <see cref="OutboxTypeMappingGenerator"/> class.
    /// </summary>
    public OutboxTypeMappingGenerator()
    {
    }

    /// <inheritdoc/>
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var messageTypes = context.SyntaxProvider
            .ForAttributeWithMetadataName(
                OutboxMessageAttr,
                predicate: static (node, _) => node is BaseTypeDeclarationSyntax,
                transform: static (ctx, _) =>
                {
                    var symbol = (INamedTypeSymbol)ctx.TargetSymbol;
                    var attr = ctx.Attributes[0];
                    var alias = attr.ConstructorArguments.Length > 0
                        ? attr.ConstructorArguments[0].Value?.ToString() ?? symbol.Name
                        : symbol.Name;

                    var location = symbol.Locations.Length > 0
                        ? DiagnosticLocationInfo.From(symbol.Locations[0])
                        : default;

                    return new MessageTypeInfo(
                        RuntimeFullName: GetRuntimeFullName(symbol),
                        CSharpTypeName: GetCSharpTypeName(symbol),
                        Alias: alias,
                        IsInvalidType: symbol.IsGenericType || symbol.IsStatic || IsInaccessibleFromGeneratedCode(symbol),
                        Location: location);
                })
            .Collect();

        var compilationCheck = context.CompilationProvider.Select(static (compilation, _) =>
        {
            var hasOutboxAttr = compilation.GetTypeByMetadataName(OutboxMessageAttr) is not null;
            var hasNonGeneratedTree = false;
            var firstNonGenPath = string.Empty;

            if (hasOutboxAttr)
            {
                foreach (var tree in compilation.SyntaxTrees)
                {
                    if (tree.FilePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase) ||
                        tree.FilePath.EndsWith(".Generated.cs", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    hasNonGeneratedTree = true;
                    firstNonGenPath = tree.FilePath ?? string.Empty;
                    break;
                }
            }

            return new CompilationCheckInfo(hasOutboxAttr, hasNonGeneratedTree, firstNonGenPath);
        });

        var combined = messageTypes.Combine(compilationCheck);

        context.RegisterSourceOutput(combined, static (spc, source) => GenerateCode(spc, source.Left, source.Right));
    }

    private static void GenerateCode(
        SourceProductionContext spc,
        ImmutableArray<MessageTypeInfo> types,
        CompilationCheckInfo compilationInfo)
    {
        if (types.IsEmpty)
        {
            if (compilationInfo.HasOutboxAttribute)
            {
                var diagnosticLocation = compilationInfo.HasNonGeneratedTree
                    ? Location.Create(compilationInfo.FirstNonGeneratedFilePath, default, default)
                    : Location.None;

                spc.ReportDiagnostic(Diagnostic.Create(NoMessageTypesDiagnostic, diagnosticLocation));
            }

            return;
        }

        var validTypes = new List<MessageTypeInfo>();
        var aliasMap = new Dictionary<string, MessageTypeInfo>(StringComparer.OrdinalIgnoreCase);

        foreach (var t in types.Distinct())
        {
            if (t.IsInvalidType)
            {
                spc.ReportDiagnostic(Diagnostic.Create(GenericTypeDiagnostic, t.Location.ToLocation(), t.RuntimeFullName));
                continue;
            }

            if (aliasMap.TryGetValue(t.Alias, out var existing))
            {
                if (!string.Equals(existing.RuntimeFullName, t.RuntimeFullName, StringComparison.Ordinal))
                {
                    spc.ReportDiagnostic(Diagnostic.Create(DuplicateAliasDiagnostic, t.Location.ToLocation(), t.Alias, existing.RuntimeFullName));
                }

                continue;
            }

            aliasMap[t.Alias] = t;
            validTypes.Add(t);
        }

        GenerateRegistrationExtensions(spc, validTypes);
        GenerateJsonSerializerContext(spc, validTypes);
    }

    internal static string GetRuntimeFullName(INamedTypeSymbol symbol)
    {
        if (symbol.ContainingType is null)
        {
            return symbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat)
                .Replace("global::", string.Empty)
                .Replace("@", string.Empty);
        }

        return GetRuntimeFullName(symbol.ContainingType) + "+" + symbol.Name;
    }

    internal static string GetCSharpTypeName(INamedTypeSymbol symbol) =>
        symbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    private static bool IsInaccessibleFromGeneratedCode(INamedTypeSymbol symbol)
    {
        if (symbol.IsFileLocal)
        {
            return true;
        }

        for (var current = symbol; current is not null; current = current.ContainingType)
        {
            if (current.DeclaredAccessibility is not (Accessibility.Public or Accessibility.Internal or Accessibility.ProtectedOrInternal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Computes a deterministic hash of the given string using a DJB2-style polynomial.
    /// This avoids the non-deterministic behaviour of <see cref="string.GetHashCode()"/> which uses
    /// a randomized seed in .NET, causing different values across different build processes.
    /// The output is always non-negative.
    /// </summary>
    internal static int GetDeterministicHash(string value)
    {
        unchecked
        {
            var hash = 17;
            foreach (var c in value)
            {
                hash = (hash * 31) + c;
            }

            return hash & 0x7FFFFFFF;
        }
    }

    private static void GenerateRegistrationExtensions(
        SourceProductionContext spc,
        List<MessageTypeInfo> types)
    {
        var sb = new StringBuilder();
        sb.AppendLine("// <auto-generated />");
        sb.AppendLine("// Generated by EricksonLopez.Outbox.SourceGenerators");
        sb.AppendLine("#nullable enable");
        sb.AppendLine("using System;");
        sb.AppendLine("using System.Collections.Generic;");
        sb.AppendLine("using System.Collections.Frozen;");
        sb.AppendLine("using System.Collections.Immutable;");
        sb.AppendLine("using Microsoft.Extensions.DependencyInjection;");
        sb.AppendLine("using Microsoft.Extensions.DependencyInjection.Extensions;");
        sb.AppendLine("using System.Text.Json.Serialization;");
        sb.AppendLine("using EricksonLopez.Outbox.Serialization;");
        sb.AppendLine();
        sb.AppendLine("namespace EricksonLopez.Outbox.Generated;");
        sb.AppendLine();

        sb.AppendLine("internal sealed class GeneratedMessageTypeResolver : IOutboxMessageTypeResolver");
        sb.AppendLine("{");
        sb.AppendLine("    private static readonly IReadOnlyDictionary<string, Type> _mappings;");
        sb.AppendLine("    static GeneratedMessageTypeResolver()");
        sb.AppendLine("    {");
        sb.AppendLine("        // FrozenDictionary: build from temp dict, freeze at class init (done once).");
        sb.AppendLine("        var builder = new Dictionary<string, Type>(StringComparer.OrdinalIgnoreCase);");
        foreach (var t in types)
        {
            var aliasLiteral = SymbolDisplay.FormatLiteral(t.Alias, quote: true);
            sb.AppendLine($"        builder[{aliasLiteral}] = typeof({t.CSharpTypeName});");
        }

        sb.AppendLine("        _mappings = builder.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    public Type? Resolve(string alias)");
        sb.AppendLine("    {");
        sb.AppendLine("        if (_mappings.TryGetValue(alias, out var type)) return type;");
        sb.AppendLine("        return null;");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    public bool TryGetAlias(Type messageType, out string? alias)");
        sb.AppendLine("    {");
        sb.AppendLine("        alias = null;");
        sb.AppendLine("        var name = messageType.FullName;");
        sb.AppendLine("        if (name == null) return false;");
        sb.AppendLine("        switch (name)");
        sb.AppendLine("        {");
        foreach (var t in types)
        {
            var runtimeNameLiteral = SymbolDisplay.FormatLiteral(t.RuntimeFullName, quote: true);
            var aliasLiteral = SymbolDisplay.FormatLiteral(t.Alias, quote: true);
            sb.AppendLine($"            case {runtimeNameLiteral}: alias = {aliasLiteral}; return true;");
        }

        sb.AppendLine("            default: return false;");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    public string GetAlias(Type messageType)");
        sb.AppendLine("    {");
        sb.AppendLine("        if (TryGetAlias(messageType, out var alias)) return alias!;");
        sb.AppendLine("        throw new InvalidOperationException($\"Type '{messageType.FullName}' is not registered.\");");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    public IReadOnlyDictionary<string, Type> GetAllMappings() => _mappings;");
        sb.AppendLine("}");
        sb.AppendLine();
        sb.AppendLine("/// <summary>");
        sb.AppendLine("/// Provides source-generated outbox type mapping and NativeAOT JSON validation extensions.");
        sb.AppendLine("/// </summary>");
        sb.AppendLine("internal static partial class OutboxRegistrationExtensions");
        sb.AppendLine("{");
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Registers the source-generated <see cref=\"IOutboxMessageTypeResolver\"/> (alias\u2192Type resolver).");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <remarks>");
        sb.AppendLine("    /// For NativeAOT serialization, also call");
        sb.AppendLine("    /// <see cref=\"UseGeneratedTypes(global::EricksonLopez.Outbox.OutboxOptions, global::System.Text.Json.Serialization.JsonSerializerContext)\"/>");
        sb.AppendLine("    /// passing your <c>JsonSerializerContext</c> decorated with");
        sb.AppendLine("    /// <c>[JsonSerializable(typeof(YourMessageType))]</c>.");
        sb.AppendLine("    /// See <c>OutboxJsonContext.g.cs</c> in your obj/ folder for the exact template to use.");
        sb.AppendLine("    /// </remarks>");
        sb.AppendLine("    /// <param name=\"options\">The <see cref=\"global::EricksonLopez.Outbox.OutboxOptions\"/> builder to configure.</param>");
        sb.AppendLine("    /// <returns>The same <paramref name=\"options\"/> instance for fluent chaining.</returns>");
        sb.AppendLine("    public static global::EricksonLopez.Outbox.OutboxOptions UseGeneratedTypes(");
        sb.AppendLine("        this global::EricksonLopez.Outbox.OutboxOptions options)");
        sb.AppendLine("    {");
        sb.AppendLine("        // TryAddSingleton: respects any IOutboxMessageTypeResolver registered prior to this call.");
        sb.AppendLine("        options.Configure(services => services.TryAddSingleton<IOutboxMessageTypeResolver, GeneratedMessageTypeResolver>());");
        sb.AppendLine("        return options;");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Registers the source-generated <see cref=\"IOutboxMessageTypeResolver\"/> and configures");
        sb.AppendLine("    /// the strict NativeAOT JSON serializer using the provided <paramref name=\"jsonContext\"/>.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <remarks>");
        sb.AppendLine("    /// <para>");
        sb.AppendLine("    /// The provided <paramref name=\"jsonContext\"/> must be a");
        sb.AppendLine("    /// <see cref=\"global::System.Text.Json.Serialization.JsonSerializerContext\"/> generated by the");
        sb.AppendLine("    /// System.Text.Json source generator, decorated with");
        sb.AppendLine("    /// <c>[JsonSerializable(typeof(YourMessageType))]</c> for every");
        sb.AppendLine("    /// type annotated with <c>[OutboxMessage]</c> in your assembly.");
        sb.AppendLine("    /// </para>");
        sb.AppendLine("    /// <para>");
        sb.AppendLine("    /// See <c>OutboxJsonContext.g.cs</c> in your <c>obj/</c> folder for the exact");
        sb.AppendLine("    /// copy-pasteable template.");
        sb.AppendLine("    /// </para>");
        sb.AppendLine("    /// </remarks>");
        sb.AppendLine("    /// <param name=\"options\">The <see cref=\"global::EricksonLopez.Outbox.OutboxOptions\"/> builder to configure.</param>");
        sb.AppendLine("    /// <param name=\"jsonContext\">The source-generated <see cref=\"global::System.Text.Json.Serialization.JsonSerializerContext\"/> containing metadata for all outbox message types.</param>");
        sb.AppendLine("    /// <returns>The same <paramref name=\"options\"/> instance for fluent chaining.</returns>");
        sb.AppendLine("    /// <exception cref=\"global::System.ArgumentNullException\"><paramref name=\"jsonContext\"/> is <see langword=\"null\"/>.</exception>");
        sb.AppendLine("    /// <exception cref=\"global::System.InvalidOperationException\">One or more <c>[OutboxMessage]</c> types are missing <c>[JsonSerializable]</c> registration in <paramref name=\"jsonContext\"/>.</exception>");
        sb.AppendLine("    public static global::EricksonLopez.Outbox.OutboxOptions UseGeneratedTypes(");
        sb.AppendLine("        this global::EricksonLopez.Outbox.OutboxOptions options,");
        sb.AppendLine("        global::System.Text.Json.Serialization.JsonSerializerContext jsonContext)");
        sb.AppendLine("    {");
        sb.AppendLine("        // P1-1 AUDIT FIX: Validate that all [OutboxMessage] types have a matching");
        sb.AppendLine("        // [JsonSerializable] entry in the user's JsonSerializerContext.");
        sb.AppendLine("        // This catches the #1 user mistake at startup instead of at runtime.");
        sb.AppendLine("        ValidateJsonSerializerContext(jsonContext);");
        sb.AppendLine("        options.UseGeneratedTypes();");
        sb.AppendLine("        options.UseSerializer(new global::EricksonLopez.Outbox.Serialization.NativeAotJsonSerializer(jsonContext));");
        sb.AppendLine("        return options;");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Returns the complete list of message type aliases registered by this source-generated resolver.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <remarks>");
        sb.AppendLine("    /// Intended for startup validation: call this method during application startup to");
        sb.AppendLine("    /// enumerate all registered aliases and verify they match your <c>JsonSerializerContext</c>.");
        sb.AppendLine("    /// <example>");
        sb.AppendLine("    /// <code>");
        sb.AppendLine("    /// var aliases = OutboxRegistrationExtensions.GetRegisteredAliases();");
        sb.AppendLine("    /// // aliases contains all [OutboxMessage] aliases discovered at compile time.");
        sb.AppendLine("    /// </code>");
        sb.AppendLine("    /// </example>");
        sb.AppendLine("    /// </remarks>");
        sb.AppendLine("    /// <returns>A read-only collection of all registered message type aliases.</returns>");
        sb.AppendLine("    public static global::System.Collections.Generic.IReadOnlyList<string> GetRegisteredAliases()");
        sb.AppendLine("    {");
        sb.Append("        return new string[] { ");
        sb.Append(string.Join(", ", types.Select(static t => SymbolDisplay.FormatLiteral(t.Alias, quote: true))));
        sb.AppendLine(" };");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Returns the complete list of CLR types registered by this source-generated resolver.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <remarks>");
        sb.AppendLine("    /// Use this during startup to verify that all registered types are also");
        sb.AppendLine("    /// included in your <c>JsonSerializerContext</c> for NativeAOT compatibility.");
        sb.AppendLine("    /// </remarks>");
        sb.AppendLine("    /// <returns>A read-only collection of all registered message CLR types.</returns>");
        sb.AppendLine("    public static global::System.Collections.Generic.IReadOnlyList<global::System.Type> GetRegisteredTypes()");
        sb.AppendLine("    {");
        sb.Append("        return new global::System.Type[] { ");
        sb.Append(string.Join(", ", types.Select(static t => $"typeof({t.CSharpTypeName})")));
        sb.AppendLine(" };");
        sb.AppendLine("    }");
        sb.AppendLine();
        sb.AppendLine("    /// <summary>");
        sb.AppendLine("    /// Validates that the provided <paramref name=\"jsonContext\"/> contains");
        sb.AppendLine("    /// <c>JsonTypeInfo</c> for every <c>[OutboxMessage]</c>-decorated type discovered at compile time.");
        sb.AppendLine("    /// </summary>");
        sb.AppendLine("    /// <remarks>");
        sb.AppendLine("    /// <para>");
        sb.AppendLine("    /// Call this method at application startup (e.g., in <c>Program.cs</c> or a hosted service)");
        sb.AppendLine("    /// to fail fast if any message type is missing from the <c>JsonSerializerContext</c>.");
        sb.AppendLine("    /// </para>");
        sb.AppendLine("    /// <para>");
        sb.AppendLine("    /// Without this check, a missing <c>[JsonSerializable]</c> attribute will cause a");
        sb.AppendLine("    /// <c>NullReferenceException</c> or <c>NotSupportedException</c> at runtime when the outbox");
        sb.AppendLine("    /// attempts to serialize the unregistered type — typically only in production under load.");
        sb.AppendLine("    /// </para>");
        sb.AppendLine("    /// <example>");
        sb.AppendLine("    /// <code>");
        sb.AppendLine("    /// // In Program.cs or a hosted service:");
        sb.AppendLine("    /// OutboxRegistrationExtensions.ValidateJsonSerializerContext(MyJsonContext.Default);");
        sb.AppendLine("    /// </code>");
        sb.AppendLine("    /// </example>");
        sb.AppendLine("    /// </remarks>");
        sb.AppendLine("    /// <param name=\"jsonContext\">The <see cref=\"global::System.Text.Json.Serialization.JsonSerializerContext\"/> to validate against.</param>");
        sb.AppendLine("    /// <exception cref=\"global::System.ArgumentNullException\"><paramref name=\"jsonContext\"/> is <see langword=\"null\"/>.</exception>");
        sb.AppendLine("    /// <exception cref=\"global::System.InvalidOperationException\">");
        sb.AppendLine("    /// One or more <c>[OutboxMessage]</c> types are not registered in <paramref name=\"jsonContext\"/>.");
        sb.AppendLine("    /// The exception message lists all missing types for remediation.");
        sb.AppendLine("    /// </exception>");
        sb.AppendLine("    public static void ValidateJsonSerializerContext(");
        sb.AppendLine("        global::System.Text.Json.Serialization.JsonSerializerContext jsonContext)");
        sb.AppendLine("    {");
        sb.AppendLine("        global::System.ArgumentNullException.ThrowIfNull(jsonContext);");
        sb.AppendLine("        var missingTypes = new global::System.Collections.Generic.List<string>();");
        sb.AppendLine("        var registeredTypes = GetRegisteredTypes();");
        sb.AppendLine("        for (int i = 0; i < registeredTypes.Count; i++)");
        sb.AppendLine("        {");
        sb.AppendLine("            var type = registeredTypes[i];");
        sb.AppendLine("            if (jsonContext.GetTypeInfo(type) == null)");
        sb.AppendLine("            {");
        sb.AppendLine("                missingTypes.Add(type.FullName ?? type.Name);");
        sb.AppendLine("            }");
        sb.AppendLine("        }");
        sb.AppendLine("        if (missingTypes.Count > 0)");
        sb.AppendLine("        {");
        sb.AppendLine("            throw new global::System.InvalidOperationException(");
        sb.AppendLine("                $\"The following [OutboxMessage] types are missing [JsonSerializable] in your JsonSerializerContext: \" +");
        sb.AppendLine("                $\"{string.Join(\", \", missingTypes)}. \" +");
        sb.AppendLine("                $\"Add [JsonSerializable(typeof(T))] for each missing type to your JsonSerializerContext class. \" +");
        sb.AppendLine("                $\"See the generated template in obj/OutboxJsonContext.g.cs for the exact attributes to copy.\");");
        sb.AppendLine("        }");
        sb.AppendLine("    }");
        sb.AppendLine("}");
        sb.AppendLine();

        spc.AddSource("OutboxRegistrationExtensions.g.cs", SourceText.From(sb.ToString(), Encoding.UTF8));
    }

    private static void GenerateJsonSerializerContext(
        SourceProductionContext spc,
        List<MessageTypeInfo> types)
    {
        var sb = new StringBuilder();
        sb.AppendLine("// <auto-generated />");
        sb.AppendLine("// Generated by EricksonLopez.Outbox.SourceGenerators");
        sb.AppendLine("//");
        sb.AppendLine("// STJ SOURCE GENERATOR LIMITATION (Roslyn design constraint):");
        sb.AppendLine("// The System.Text.Json source generator cannot process files emitted by other");
        sb.AppendLine("// source generators in the same compilation pass. This is a known Roslyn");
        sb.AppendLine("// constraint (https://github.com/dotnet/roslyn/issues/57239) with no current workaround.");
        sb.AppendLine("//");
        sb.AppendLine("// ACTION REQUIRED — COPY THIS TEMPLATE INTO YOUR PROJECT:");
        sb.AppendLine("// 1. Create a new file (e.g., OutboxJsonContext.cs) in your project.");
        sb.AppendLine("// 2. Copy the content of the template below (between the /* and */) into that file.");
        sb.AppendLine("// 3. Replace 'Your.Namespace.Here' with your actual project namespace.");
        sb.AppendLine("// 4. In your DI setup, call: options.UseGeneratedTypes(OutboxGeneratedJsonContext.Default);");
        sb.AppendLine("//");
        sb.AppendLine("// This template is kept up-to-date: when you add or remove [OutboxMessage] types,");
        sb.AppendLine("// rebuild your project and re-copy the updated template.");
        sb.AppendLine("/*");
        sb.AppendLine("using System.Text.Json.Serialization;");
        sb.AppendLine();
        sb.AppendLine("namespace Your.Namespace.Here;");
        sb.AppendLine();
        sb.AppendLine("[JsonSourceGenerationOptions(");
        sb.AppendLine("    WriteIndented = false,");
        sb.AppendLine("    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,");
        sb.AppendLine("    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]");
        foreach (var t in types)
        {
            sb.AppendLine($"[JsonSerializable(typeof({t.CSharpTypeName}))]");
        }

        sb.AppendLine("public partial class OutboxGeneratedJsonContext : JsonSerializerContext { }");
        sb.AppendLine("*/");
        sb.AppendLine();

        spc.AddSource("OutboxJsonContext.g.cs", SourceText.From(sb.ToString(), Encoding.UTF8));
    }

    private readonly record struct DiagnosticLocationInfo(
        bool HasLocation,
        string FilePath,
        TextSpan Span,
        LinePositionSpan LineSpan)
    {
        public static DiagnosticLocationInfo From(Location? location)
        {
            if (location is null || location == Location.None || !location.IsInSource)
            {
                return default;
            }

            var lineSpan = location.GetLineSpan();
            return new DiagnosticLocationInfo(
                HasLocation: true,
                FilePath: location.SourceTree?.FilePath ?? lineSpan.Path ?? string.Empty,
                Span: location.SourceSpan,
                LineSpan: lineSpan.Span);
        }

        public Location ToLocation() =>
            HasLocation ? Location.Create(FilePath, Span, LineSpan) : Location.None;
    }

    private readonly record struct CompilationCheckInfo(
        bool HasOutboxAttribute,
        bool HasNonGeneratedTree,
        string FirstNonGeneratedFilePath);

    private readonly record struct MessageTypeInfo(
        string RuntimeFullName,
        string CSharpTypeName,
        string Alias,
        bool IsInvalidType,
        DiagnosticLocationInfo Location);
}
