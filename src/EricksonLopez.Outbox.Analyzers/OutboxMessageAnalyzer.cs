// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Linq;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace EricksonLopez.Outbox.Analyzers;

/// <summary>
/// Provides a Roslyn diagnostic analyzer that enforces Outbox design patterns and invariants at compile time.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class OutboxMessageAnalyzer : DiagnosticAnalyzer
{
    /// <summary>
    /// Defines the diagnostic identifier for missing message identifier properties.
    /// </summary>
    public const string MissingIdDiagnosticId = "OUTBOX001";

    /// <summary>
    /// Defines the diagnostic rule descriptor for missing message identifier properties.
    /// </summary>
    public static readonly DiagnosticDescriptor MissingIdRule = new(
        id: MissingIdDiagnosticId,
        title: "Message type missing 'Guid Id' property",
        messageFormat: "Type '{0}' is missing a public 'Guid Id' property required for outbox identification.",
        category: "Design",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Outbox messages must have an explicit 'Guid Id' property to guarantee unique delivery tracking.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox001");

    /// <summary>
    /// Defines the diagnostic identifier for missing message aliases.
    /// </summary>
    public const string MissingAliasDiagnosticId = "OUTBOX002";

    /// <summary>
    /// Defines the diagnostic rule descriptor for missing message aliases.
    /// </summary>
    public static readonly DiagnosticDescriptor MissingAliasRule = new(
        id: MissingAliasDiagnosticId,
        title: "Missing [OutboxMessage] attribute",
        messageFormat: "Type '{0}' is missing the [OutboxMessage(\"alias\")] attribute. NativeAOT serialization will fail at runtime.",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "All types stored via IOutbox<T>.StoreAsync must be decorated with [OutboxMessage(\"alias\")] to guarantee NativeAOT-safe, reflection-free serialization.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox002");

    /// <summary>
    /// Defines the diagnostic identifier for non-idempotent consumers.
    /// </summary>
    public const string NonIdempotentConsumerDiagnosticId = "OUTBOX003";

    /// <summary>
    /// Defines the diagnostic rule descriptor for non-idempotent consumers.
    /// </summary>
    public static readonly DiagnosticDescriptor NonIdempotentConsumerRule = new(
        id: NonIdempotentConsumerDiagnosticId,
        title: "Consumer is not idempotent",
        messageFormat: "Type '{0}' handles messages but is not decorated with [InboxConsumer]. Without idempotency, duplicate messages will cause side-effect duplication.",
        category: "Reliability",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Consumers should implement the Inbox pattern via [InboxConsumer] to handle at-least-once delivery safely.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox003");

    /// <summary>
    /// Defines the diagnostic identifier for infinite retry configurations.
    /// </summary>
    public const string InfiniteRetriesDiagnosticId = "OUTBOX004";

    /// <summary>
    /// Defines the diagnostic rule descriptor for infinite retry configurations.
    /// </summary>
    public static readonly DiagnosticDescriptor InfiniteRetriesRule = new(
        id: InfiniteRetriesDiagnosticId,
        title: "Potentially infinite retry configuration",
        messageFormat: "MaxAttempts = {0} detected. Values <= 0 or > 100 indicate a likely misconfiguration that can cause message queue buildup.",
        category: "Configuration",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Configure MaxAttempts to a reasonable finite value (1-50) to prevent infinite retry loops.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox004");

    /// <summary>
    /// Defines the diagnostic identifier for missing serializer configurations.
    /// </summary>
    public const string SerializationConfigDiagnosticId = "OUTBOX005";

    /// <summary>
    /// Defines the diagnostic rule descriptor for missing serializer configurations.
    /// </summary>
    public static readonly DiagnosticDescriptor SerializationConfigRule = new(
        id: SerializationConfigDiagnosticId,
        title: "Missing serializer in Outbox options",
        messageFormat: "No configured JsonSerializerContext was found.",
        category: "Configuration",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Configure a source-generated or AOT-safe serializer on OutboxOptions.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox005");

    /// <summary>
    /// Defines the diagnostic identifier for unregistered AOT JSON types.
    /// </summary>
    public const string MissingJsonSerializableDiagnosticId = "OUTBOX013";

    /// <summary>
    /// Defines the diagnostic rule descriptor for unregistered AOT JSON types.
    /// </summary>
    public static readonly DiagnosticDescriptor MissingJsonSerializableRule = new(
        id: MissingJsonSerializableDiagnosticId,
        title: "Message type not registered for AOT JSON serialization",
        messageFormat: "The message type '{0}' is not registered using [JsonSerializable] in the JsonSerializerContext.",
        category: "Configuration",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "All messages must be registered with [JsonSerializable] in your JsonSerializerContext for NativeAOT support.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox013",
        customTags: new[] { WellKnownDiagnosticTags.CompilationEnd });

    /// <summary>
    /// Defines the diagnostic identifier for missing integration event outbox attributes.
    /// </summary>
    public const string MissingOutboxMessageAttributeDiagnosticId = "OUTBOX006";

    /// <summary>
    /// Defines the diagnostic rule descriptor for missing integration event outbox attributes.
    /// </summary>
    public static readonly DiagnosticDescriptor MissingOutboxMessageAttributeRule = new(
        id: MissingOutboxMessageAttributeDiagnosticId,
        title: "IIntegrationEvent implementer missing [OutboxMessage] attribute",
        messageFormat: "Type '{0}' implements IIntegrationEvent but is missing [OutboxMessage(\"alias\")]. " +
                       "The NativeAOT message type resolver will throw KeyNotFoundException at runtime.",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "All types that implement IIntegrationEvent and are stored via the Outbox must be " +
                     "decorated with [OutboxMessage(\"alias\")] to guarantee that the source-generated " +
                     "type resolver (NativeAOT-safe) can serialize and deserialize them.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox006");

    /// <summary>
    /// Defines the diagnostic identifier for null transaction invocations.
    /// </summary>
    public const string NullTransactionDiagnosticId = "OUTBOX007";

    /// <summary>
    /// Defines the diagnostic rule descriptor for null transaction invocations.
    /// </summary>
    public static readonly DiagnosticDescriptor NullTransactionRule = new(
        id: NullTransactionDiagnosticId,
        title: "StoreAsync called without a transaction",
        messageFormat: "StoreAsync is called with a null transaction. " +
                       "The Transactional Outbox pattern requires the outbox write to be part of the same DB transaction as the business operation. " +
                       "Pass the active transaction to guarantee atomicity.",
        category: "Reliability",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Outbox writes must be transactional. If StoreAsync receives null, messages may be " +
                     "persisted without the accompanying business transaction, violating the transactional atomicity and at-least-once delivery guarantee.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox007");

    /// <summary>
    /// Defines the diagnostic identifier for abandoned message builder instances.
    /// </summary>
    public const string AbandonedBuilderDiagnosticId = "OUTBOX008";

    /// <summary>
    /// Defines the diagnostic rule descriptor for abandoned message builder instances.
    /// </summary>
    public static readonly DiagnosticDescriptor AbandonedBuilderRule = new(
        id: AbandonedBuilderDiagnosticId,
        title: "Outbox message builder abandoned",
        messageFormat: "The outbox message builder was abandoned without calling StoreAsync. The message will not be saved.",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Always call StoreAsync(transaction) at the end of the IOutboxMessageBuilder chain.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox008");

    /// <summary>
    /// Defines the diagnostic identifier for zero maximum retries configurations.
    /// </summary>
    public const string ZeroMaxRetriesDiagnosticId = "OUTBOX009";

    /// <summary>
    /// Defines the diagnostic rule descriptor for zero maximum retries configurations.
    /// </summary>
    public static readonly DiagnosticDescriptor ZeroMaxRetriesRule = new(
        id: ZeroMaxRetriesDiagnosticId,
        title: "MaxRetryCount set to 0",
        messageFormat: "MaxRetryCount is set to 0. All failing messages will be immediately dead-lettered without any retries.",
        category: "Configuration",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Setting MaxRetryCount to 0 disables the transient fault tolerance mechanism of the outbox pattern.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox009");

    /// <summary>
    /// Defines the diagnostic identifier for low reclaim/stale lease timeout configurations.
    /// </summary>
    public const string StaleLeaseTimeoutDiagnosticId = "OUTBOX011";

    /// <summary>
    /// Defines the diagnostic rule descriptor for low reclaim/stale lease timeout configurations.
    /// </summary>
    public static readonly DiagnosticDescriptor StaleLeaseTimeoutRule = new(
        id: StaleLeaseTimeoutDiagnosticId,
        title: "Stale lease timeout configured too low",
        messageFormat: "ReclaimTimeout is configured below 30 seconds ({0}s). Stale lease timeout should be at least 30 seconds to prevent premature lease reclamation.",
        category: "Reliability",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Stale lease timeout (ReclaimTimeout) configured too low (< 30s) may lead to concurrent lease stealing while the current worker is still processing the message.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox011");

    /// <summary>
    /// Defines the diagnostic identifier for default dispatch result returns.
    /// </summary>
    public const string DefaultDispatchResultDiagnosticId = "OUTBOX012";

    /// <summary>
    /// Defines the diagnostic rule descriptor for default dispatch result returns.
    /// </summary>
    public static readonly DiagnosticDescriptor DefaultDispatchResultRule = new(
        id: DefaultDispatchResultDiagnosticId,
        title: "IBrokerPublisher returns default(DispatchResult)",
        messageFormat: "'{0}.PublishRawAsync' returns 'default' which is an invalid DispatchResult state (Success=false, ShouldRetry=false, Error=null). " +
                       "Use DispatchResult.Ok(), DispatchResult.FailAndRetry(ex), or DispatchResult.FailFatal(ex) instead.",
        category: "Reliability",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "Returning default(DispatchResult) from IBrokerPublisher.PublishRawAsync causes the dispatcher " +
                     "to dead-letter the message with no error context. Always return a valid DispatchResult factory result.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox012");

    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics =>
        ImmutableArray.Create(
            MissingIdRule,
            MissingAliasRule,
            NonIdempotentConsumerRule,
            InfiniteRetriesRule,
            SerializationConfigRule,
            MissingJsonSerializableRule,
            MissingOutboxMessageAttributeRule,
            NullTransactionRule,
            AbandonedBuilderRule,
            ZeroMaxRetriesRule,
            StaleLeaseTimeoutRule,
            DefaultDispatchResultRule);

    /// <inheritdoc/>
    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();

        // OUTBOX001 + OUTBOX002: Scan IOutbox / IOutboxCollector / extension StoreAsync, Publish, Enqueue, EnqueueAsync call sites
        context.RegisterSyntaxNodeAction(AnalyzeGenericInvocation, SyntaxKind.InvocationExpression);

        // OUTBOX007: Scan StoreAsync / EnqueueAsync calls for null or default transaction argument
        context.RegisterSyntaxNodeAction(AnalyzeStoreAsyncNullTransaction, SyntaxKind.InvocationExpression);

        // OUTBOX003: Scan class declarations to detect message handler types missing idempotency
        context.RegisterSymbolAction(AnalyzeConsumerType, SymbolKind.NamedType);

        // OUTBOX004: Scan object creation expressions for retry/backoff policy constructors with bad MaxAttempts
        context.RegisterSyntaxNodeAction(
            AnalyzeRetryPolicyCreation,
            SyntaxKind.ObjectCreationExpression,
            SyntaxKind.ImplicitObjectCreationExpression);

        // OUTBOX005: Scan AddOutbox() call sites to detect missing serializer configuration
        context.RegisterSyntaxNodeAction(AnalyzeOutboxOptionsConfiguration, SyntaxKind.InvocationExpression);

        // OUTBOX006: Scan type declarations for IIntegrationEvent implementers missing [OutboxMessage]
        context.RegisterSymbolAction(AnalyzeIntegrationEventType, SymbolKind.NamedType);

        // OUTBOX013: Validate all [OutboxMessage] types in source assembly are registered in JsonSerializerContext (unless binary serializer is used)
        context.RegisterCompilationStartAction(InitializeJsonSerializerContextCompilationAnalysis);

        // OUTBOX008, OUTBOX009, OUTBOX011: Use Operations for expression statement, variable declarator, and assignment analysis
        context.RegisterOperationAction(AnalyzeAbandonedBuilder, OperationKind.ExpressionStatement);
        context.RegisterOperationAction(AnalyzeAbandonedBuilderLocalDeclaration, OperationKind.VariableDeclarator);
        context.RegisterOperationAction(AnalyzeAssignment, OperationKind.SimpleAssignment);

        // OUTBOX012: Detect return default / new DispatchResult() in IBrokerPublisher.PublishRawAsync implementations
        context.RegisterSyntaxNodeAction(AnalyzeBrokerPublisherDefaultReturn, SyntaxKind.MethodDeclaration);
    }

    private static void AnalyzeGenericInvocation(SyntaxNodeAnalysisContext ctx)
    {
        var invocation = (InvocationExpressionSyntax)ctx.Node;

        if (ctx.SemanticModel.GetSymbolInfo(invocation, ctx.CancellationToken).Symbol is not IMethodSymbol method)
        {
            return;
        }

        if (method.Name is not ("StoreAsync" or "Publish" or "Enqueue" or "EnqueueAsync"))
        {
            return;
        }

        if (!IsOutboxProducerTargetType(method.ContainingType))
        {
            return;
        }

        foreach (var typeArg in method.TypeArguments)
        {
            if (typeArg is not INamedTypeSymbol namedType)
            {
                continue;
            }

            // Skip primitive / system framework types passed directly in generic overload tests (e.g. int, object, string)
            var typeNs = namedType.ContainingNamespace?.ToDisplayString();
            if (namedType.SpecialType != SpecialType.None ||
                string.Equals(typeNs, "System", StringComparison.Ordinal))
            {
                continue;
            }

            var targetLocation = ResolveMessageTypeDiagnosticLocation(namedType, ctx.Compilation, invocation, ctx.CancellationToken);

            // OUTBOX002 — Missing [OutboxMessage] attribute
            var hasAttr = HasOutboxMessageAttribute(namedType);
            if (!hasAttr)
            {
                ctx.ReportDiagnostic(Diagnostic.Create(MissingAliasRule, targetLocation, namedType.Name));
            }

            // OUTBOX001 — Missing 'Guid Id' property (including base types and implemented interfaces)
            var hasIdProp = HasGuidIdProperty(namedType);
            if (!hasIdProp)
            {
                ctx.ReportDiagnostic(Diagnostic.Create(MissingIdRule, targetLocation, namedType.Name));
            }
        }
    }

    private static bool IsOutboxProducerTargetType(INamedTypeSymbol? containingType)
    {
        if (containingType is null)
        {
            return false;
        }

        var ns = containingType.ContainingNamespace?.ToDisplayString();
        if (ns?.StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true &&
            containingType.Name is "IOutbox" or "IOutboxCollector" or "OutboxPublishExtensions" or "OutboxExtensions")
        {
            return true;
        }

        return containingType.AllInterfaces.Any(static i =>
            i.Name is "IOutbox" or "IOutboxCollector" &&
            i.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true);
    }

    private static Location ResolveMessageTypeDiagnosticLocation(
        INamedTypeSymbol namedType,
        Compilation compilation,
        InvocationExpressionSyntax fallbackInvocation,
        CancellationToken ct)
    {
        foreach (var syntaxRef in namedType.DeclaringSyntaxReferences)
        {
            if (compilation.ContainsSyntaxTree(syntaxRef.SyntaxTree))
            {
                var syntax = syntaxRef.GetSyntax(ct);
                if (syntax is BaseTypeDeclarationSyntax typeDecl)
                {
                    return typeDecl.Identifier.GetLocation();
                }

                return syntax.GetLocation();
            }
        }

        return fallbackInvocation.GetLocation();
    }

    private static bool HasOutboxMessageAttribute(INamedTypeSymbol namedType)
    {
        for (var current = namedType; current is not null; current = current.BaseType)
        {
            foreach (var a in current.GetAttributes())
            {
                if (a.AttributeClass?.Name is "OutboxMessageAttribute" or "OutboxMessage" &&
                    (a.AttributeClass.ContainingNamespace is null ||
                     a.AttributeClass.ContainingNamespace.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) ||
                     a.AttributeClass.ContainingNamespace.IsGlobalNamespace))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static bool HasGuidIdProperty(INamedTypeSymbol namedType)
    {
        for (var current = namedType; current is not null; current = current.BaseType)
        {
            if (current.GetMembers()
                .OfType<IPropertySymbol>()
                .Any(static p => p.Name == "Id" && p.Type.Name == "Guid"))
            {
                return true;
            }
        }

        return namedType.AllInterfaces
            .SelectMany(static iface => iface.GetMembers().OfType<IPropertySymbol>())
            .Any(static p => p.Name == "Id" && p.Type.Name == "Guid");
    }

    private static void AnalyzeConsumerType(SymbolAnalysisContext ctx)
    {
        var typeSymbol = (INamedTypeSymbol)ctx.Symbol;

        if (typeSymbol.TypeKind != TypeKind.Class || typeSymbol.IsAbstract)
        {
            return;
        }

        var looksLikeConsumer = typeSymbol.AllInterfaces.Any(static i =>
            i.Name is "IConsumer" or "IHandleMessages" or "IMessageHandler");

        if (!looksLikeConsumer)
        {
            return;
        }

        if (HasIdempotentConsumerMechanism(typeSymbol))
        {
            return;
        }

        var location = typeSymbol.Locations[0];
        ctx.ReportDiagnostic(Diagnostic.Create(
            NonIdempotentConsumerRule,
            location,
            typeSymbol.Name));
    }

    private static bool HasIdempotentConsumerMechanism(INamedTypeSymbol typeSymbol)
    {
        for (var current = typeSymbol; current is not null; current = current.BaseType)
        {
            if (current.Name == "IdempotentEventHandler")
            {
                return true;
            }

            if (current.GetAttributes().Any(static a => IsInboxConsumerAttribute(a.AttributeClass)))
            {
                return true;
            }
        }

        foreach (var member in typeSymbol.GetMembers())
        {
            switch (member)
            {
                case IFieldSymbol field when IsInboxIdempotencyServiceType(field.Type):
                    return true;
                case IPropertySymbol prop when IsInboxIdempotencyServiceType(prop.Type):
                    return true;
                case IMethodSymbol { MethodKind: MethodKind.Constructor } ctor
                    when ctor.Parameters.Any(static p => IsInboxIdempotencyServiceType(p.Type)):
                    return true;
                case IMethodSymbol method
                    when method.GetAttributes().Any(static a => IsInboxConsumerAttribute(a.AttributeClass)):
                    return true;
            }
        }

        return false;
    }

    private static bool IsInboxConsumerAttribute(INamedTypeSymbol? attributeClass)
    {
        if (attributeClass is null)
        {
            return false;
        }

        var fullName = attributeClass.ToDisplayString();
        if (fullName is "EricksonLopez.Inbox.InboxConsumerAttribute"
            or "EricksonLopez.Inbox.IdempotentConsumerAttribute"
            or "EricksonLopez.Inbox.InboxConsumer"
            or "EricksonLopez.Inbox.IdempotentConsumer")
        {
            return true;
        }

        return attributeClass.Name is "InboxConsumerAttribute"
            or "InboxConsumer"
            or "IdempotentConsumerAttribute"
            or "IdempotentConsumer";
    }

    private static bool IsInboxIdempotencyServiceType(ITypeSymbol? type) =>
        type?.Name is "IInboxConsumerFilter" or "IInboxIdempotencyChecker" or "IIdempotencyChecker" or "IInboxStore" or "IIdempotencyRepository";

    private static void AnalyzeRetryPolicyCreation(SyntaxNodeAnalysisContext ctx)
    {
        var creation = (BaseObjectCreationExpressionSyntax)ctx.Node;

        if (ctx.SemanticModel.GetSymbolInfo(creation, ctx.CancellationToken).Symbol is not IMethodSymbol constructor)
        {
            return;
        }

        if (!IsRetryOrBackoffPolicyType(constructor.ContainingType))
        {
            return;
        }

        if (creation.ArgumentList is null)
        {
            return;
        }

        var index = 0;
        foreach (var arg in creation.ArgumentList.Arguments)
        {
            var paramName = arg.NameColon is not null
                ? arg.NameColon.Name.Identifier.Text
                : (index < constructor.Parameters.Length ? constructor.Parameters[index].Name : null);
            index++;

            if (!string.Equals(paramName, "MaxAttempts", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var constVal = ctx.SemanticModel.GetConstantValue(arg.Expression, ctx.CancellationToken);
            if (constVal.HasValue && constVal.Value is int maxAttempts && (maxAttempts <= 0 || maxAttempts > 100))
            {
                ctx.ReportDiagnostic(Diagnostic.Create(
                    InfiniteRetriesRule,
                    arg.GetLocation(),
                    maxAttempts));
            }
        }
    }

    private static bool IsRetryOrBackoffPolicyType(INamedTypeSymbol? type)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (current.Name.IndexOf("RetryPolicy", StringComparison.OrdinalIgnoreCase) >= 0 ||
                current.Name.IndexOf("BackoffPolicy", StringComparison.OrdinalIgnoreCase) >= 0)
            {
                return true;
            }
        }

        return type?.AllInterfaces.Any(static i =>
            i.Name.IndexOf("RetryPolicy", StringComparison.OrdinalIgnoreCase) >= 0) == true;
    }

    private static void AnalyzeOutboxOptionsConfiguration(SyntaxNodeAnalysisContext ctx)
    {
        var invocation = (InvocationExpressionSyntax)ctx.Node;

        if (ctx.SemanticModel.GetSymbolInfo(invocation, ctx.CancellationToken).Symbol is not IMethodSymbol method)
        {
            return;
        }

        if (method.Name != "AddOutbox")
        {
            return;
        }

        var args = invocation.ArgumentList.Arguments;
        if (args.Count == 0)
        {
            return;
        }

        var lambdaBody = (args[0].Expression as LambdaExpressionSyntax)?.Body;
        if (lambdaBody is null)
        {
            return;
        }

        var hasSerializerCall = lambdaBody.DescendantNodesAndSelf()
            .OfType<InvocationExpressionSyntax>()
            .Any(static inner =>
            {
                var calledName = inner.Expression switch
                {
                    MemberAccessExpressionSyntax m => m.Name.Identifier.Text,
                    IdentifierNameSyntax id => id.Identifier.Text,
                    _ => null
                };

                return IsSerializerRegistrationMethodName(calledName);
            });

        if (!hasSerializerCall)
        {
            ctx.ReportDiagnostic(Diagnostic.Create(
                SerializationConfigRule,
                invocation.GetLocation()));
        }
    }

    private static bool IsSerializerRegistrationMethodName(string? methodName)
    {
        if (string.IsNullOrEmpty(methodName))
        {
            return false;
        }

        return methodName is "UseSerializer"
            or "UseGeneratedTypes"
            or "UseGeneratedTypesAndSerialization"
            or "UseProtobufSerializer"
            or "UseMessagePackSerializer"
            or "UseJsonSerializer"
            || (methodName!.StartsWith("Use", StringComparison.Ordinal) &&
                methodName.EndsWith("Serializer", StringComparison.Ordinal));
    }

    private static void AnalyzeIntegrationEventType(SymbolAnalysisContext ctx)
    {
        var typeSymbol = (INamedTypeSymbol)ctx.Symbol;

        if (typeSymbol.IsAbstract || typeSymbol.TypeKind is not (TypeKind.Class or TypeKind.Struct))
        {
            return;
        }

        var implementsIntegrationEvent = typeSymbol.AllInterfaces.Any(static iface =>
            iface.Name == "IIntegrationEvent" &&
            iface.ContainingNamespace?.ToDisplayString().IndexOf("EricksonLopez", StringComparison.Ordinal) >= 0);

        if (!implementsIntegrationEvent)
        {
            return;
        }

        var hasAttribute = typeSymbol.GetAttributes().Any(static attr =>
            attr.AttributeClass?.Name is "OutboxMessageAttribute" or "OutboxMessage");

        if (!hasAttribute)
        {
            ctx.ReportDiagnostic(Diagnostic.Create(
                MissingOutboxMessageAttributeRule,
                typeSymbol.Locations[0],
                typeSymbol.Name));
        }
    }

    private static void AnalyzeStoreAsyncNullTransaction(SyntaxNodeAnalysisContext ctx)
    {
        var invocation = (InvocationExpressionSyntax)ctx.Node;

        if (ctx.SemanticModel.GetSymbolInfo(invocation, ctx.CancellationToken).Symbol is not IMethodSymbol method)
        {
            return;
        }

        if (method.Name is not ("StoreAsync" or "EnqueueAsync"))
        {
            return;
        }

        var containingType = method.ContainingType;
        var isOutboxInstanceCall =
            (containingType.Name == "IOutbox" &&
             containingType.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true) ||
            containingType.AllInterfaces.Any(static i =>
                i.Name == "IOutbox" &&
                i.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true);

        var isOutboxExtensionCall =
            !isOutboxInstanceCall &&
            containingType.Name is "OutboxExtensions" or "OutboxPublishExtensions" &&
            containingType.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true;

        if (!isOutboxInstanceCall && !isOutboxExtensionCall)
        {
            return;
        }

        var index = 0;
        foreach (var arg in invocation.ArgumentList.Arguments)
        {
            if (IsNullOrDefaultTransactionExpression(arg.Expression, ctx.SemanticModel, ctx.CancellationToken))
            {
                var isTransactionParam = false;
                if (arg.NameColon is not null)
                {
                    var paramName = arg.NameColon.Name.Identifier.Text;
                    isTransactionParam = paramName.Equals("transaction", StringComparison.OrdinalIgnoreCase) ||
                                         paramName.Equals("transactionContext", StringComparison.OrdinalIgnoreCase) ||
                                         paramName.Equals("tx", StringComparison.OrdinalIgnoreCase) ||
                                         paramName.Equals("context", StringComparison.OrdinalIgnoreCase);
                }
                else if (isOutboxInstanceCall && index == 1)
                {
                    isTransactionParam = true;
                }
                else if (index < method.Parameters.Length)
                {
                    var param = method.Parameters[index];
                    isTransactionParam = param.Name is "transaction" or "transactionContext" or "context" or "tx" ||
                                         param.Type.Name is "IOutboxTransactionContext" or "DbTransaction" or "IDbTransaction";
                }

                if (isTransactionParam)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(
                        NullTransactionRule,
                        arg.GetLocation()));
                    return;
                }
            }

            index++;
        }
    }

    private static bool IsNullOrDefaultTransactionExpression(
        ExpressionSyntax expr,
        SemanticModel semanticModel,
        CancellationToken ct)
    {
        var unwrapped = expr;
        while (unwrapped is CastExpressionSyntax or PostfixUnaryExpressionSyntax or ParenthesizedExpressionSyntax)
        {
            if (unwrapped is CastExpressionSyntax cast)
            {
                unwrapped = cast.Expression;
            }
            else if (unwrapped is PostfixUnaryExpressionSyntax postfix)
            {
                unwrapped = postfix.Operand;
            }
            else if (unwrapped is ParenthesizedExpressionSyntax paren)
            {
                unwrapped = paren.Expression;
            }
        }

        if (unwrapped is LiteralExpressionSyntax lit &&
            (lit.IsKind(SyntaxKind.NullLiteralExpression) || lit.IsKind(SyntaxKind.DefaultLiteralExpression)))
        {
            return true;
        }

        if (unwrapped is DefaultExpressionSyntax)
        {
            return true;
        }

        var constVal = semanticModel.GetConstantValue(unwrapped, ct);
        return constVal.HasValue && constVal.Value is null;
    }

    private static void AnalyzeAbandonedBuilder(OperationAnalysisContext ctx)
    {
        var expressionStatement = (IExpressionStatementOperation)ctx.Operation;
        var type = expressionStatement.Operation.Type;
        if (!IsOutboxBuilderType(type))
        {
            return;
        }

        // If the expression mutates a builder variable (e.g., `b.WithTransaction(tx);`), check whether
        // that variable is terminated via StoreAsync, returned, or passed elsewhere in the enclosing method.
        var receiverSymbol = TryGetRootReceiverSymbol(expressionStatement.Operation);
        if (receiverSymbol is not null)
        {
            if (receiverSymbol is ILocalSymbol local && HasBuilderInitializer(local, ctx.CancellationToken))
            {
                // Handled once at VariableDeclarator if never terminated, avoiding duplicate diagnostics on `b.With*(...);`
                return;
            }

            if (IsBuilderSymbolConsumedInMethod(expressionStatement.Syntax, receiverSymbol, ctx.Operation.SemanticModel, ctx.CancellationToken))
            {
                return;
            }
        }

        ctx.ReportDiagnostic(Diagnostic.Create(
            AbandonedBuilderRule,
            expressionStatement.Syntax.GetLocation(),
            type!.Name));
    }

    private static void AnalyzeAbandonedBuilderLocalDeclaration(OperationAnalysisContext ctx)
    {
        var declarator = (IVariableDeclaratorOperation)ctx.Operation;
        if (declarator.Initializer?.Value is null)
        {
            return;
        }

        var type = declarator.Symbol.Type;
        if (!IsOutboxMessageBuilderType(type))
        {
            return;
        }

        if (IsBuilderSymbolConsumedInMethod(declarator.Syntax, declarator.Symbol, ctx.Operation.SemanticModel, ctx.CancellationToken))
        {
            return;
        }

        ctx.ReportDiagnostic(Diagnostic.Create(
            AbandonedBuilderRule,
            declarator.Syntax.GetLocation(),
            type.Name));
    }

    private static bool IsOutboxBuilderType(ITypeSymbol? type)
    {
        if (type?.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) != true)
        {
            return false;
        }

        if (type.Name is "OutboxMessageBuilder" or "IOutboxMessageBuilder" or "OutboxOptionsBuilder" or "OutboxPipelineBuilder" or "IOutboxBuilder")
        {
            return true;
        }

        return type is INamedTypeSymbol namedType &&
               namedType.AllInterfaces.Any(static i =>
                   i.Name == "IOutboxMessageBuilder" &&
                   i.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true);
    }

    private static bool IsOutboxMessageBuilderType(ITypeSymbol? type)
    {
        if (type?.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) != true)
        {
            return false;
        }

        if (type.Name is "OutboxMessageBuilder" or "IOutboxMessageBuilder")
        {
            return true;
        }

        return type is INamedTypeSymbol namedType &&
               namedType.AllInterfaces.Any(static i =>
                   i.Name == "IOutboxMessageBuilder" &&
                   i.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true);
    }

    private static ISymbol? TryGetRootReceiverSymbol(IOperation operation)
    {
        var current = operation;
        while (current is IConversionOperation conv)
        {
            current = conv.Operand;
        }

        if (current is not IInvocationOperation invocation || invocation.Instance is null)
        {
            return null;
        }

        var instance = invocation.Instance;
        while (true)
        {
            while (instance is IConversionOperation conv)
            {
                instance = conv.Operand;
            }

            if (instance is IInvocationOperation chainedInvocation && chainedInvocation.Instance is not null)
            {
                instance = chainedInvocation.Instance;
                continue;
            }

            break;
        }

        return instance switch
        {
            ILocalReferenceOperation localRef => localRef.Local,
            IParameterReferenceOperation paramRef => paramRef.Parameter,
            _ => null
        };
    }

    private static bool HasBuilderInitializer(ILocalSymbol local, CancellationToken ct)
    {
        foreach (var syntaxRef in local.DeclaringSyntaxReferences)
        {
            if (syntaxRef.GetSyntax(ct) is VariableDeclaratorSyntax { Initializer.Value: not null })
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBuilderSymbolConsumedInMethod(
        SyntaxNode originNode,
        ISymbol targetSymbol,
        SemanticModel? semanticModel,
        CancellationToken ct)
    {
        if (semanticModel is null)
        {
            return true;
        }

        var enclosingRoot = originNode.Ancestors().FirstOrDefault(static n =>
            n is BaseMethodDeclarationSyntax or LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
            ?? originNode.SyntaxTree.GetRoot(ct);

        foreach (var node in enclosingRoot.DescendantNodes())
        {
            switch (node)
            {
                case InvocationExpressionSyntax inv when inv.Expression is MemberAccessExpressionSyntax ma &&
                    ma.Name.Identifier.Text == "StoreAsync":
                    {
                        var rootExpr = UnwrapFluentReceiver(ma.Expression);
                        if (rootExpr is IdentifierNameSyntax id &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(id, ct).Symbol, targetSymbol))
                        {
                            return true;
                        }

                        break;
                    }

                case ReturnStatementSyntax { Expression: not null } ret:
                    {
                        var rootExpr = UnwrapFluentReceiver(ret.Expression);
                        if (rootExpr is IdentifierNameSyntax id &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(id, ct).Symbol, targetSymbol))
                        {
                            return true;
                        }

                        break;
                    }

                case ArrowExpressionClauseSyntax arrow:
                    {
                        var rootExpr = UnwrapFluentReceiver(arrow.Expression);
                        if (rootExpr is IdentifierNameSyntax id &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(id, ct).Symbol, targetSymbol))
                        {
                            return true;
                        }

                        break;
                    }

                case ArgumentSyntax arg:
                    {
                        var rootExpr = UnwrapFluentReceiver(arg.Expression);
                        if (rootExpr is IdentifierNameSyntax id &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(id, ct).Symbol, targetSymbol))
                        {
                            return true;
                        }

                        break;
                    }

                case AssignmentExpressionSyntax assign when assign.Right is not null:
                    {
                        var rootExpr = UnwrapFluentReceiver(assign.Right);
                        if (rootExpr is IdentifierNameSyntax id &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(id, ct).Symbol, targetSymbol))
                        {
                            var leftSymbol = semanticModel.GetSymbolInfo(assign.Left, ct).Symbol;
                            if (!SymbolEqualityComparer.Default.Equals(leftSymbol, targetSymbol))
                            {
                                return true;
                            }
                        }

                        break;
                    }
            }
        }

        return false;
    }

    internal static ExpressionSyntax UnwrapFluentReceiver(ExpressionSyntax expr)
    {
        var current = expr;
        while (true)
        {
            if (current is ParenthesizedExpressionSyntax paren)
            {
                current = paren.Expression;
                continue;
            }

            if (current is InvocationExpressionSyntax inv && inv.Expression is MemberAccessExpressionSyntax ma)
            {
                current = ma.Expression;
                continue;
            }

            break;
        }

        return current;
    }

    // OUTBOX009 — MaxRetryCount = 0 (and OUTBOX004 for MaxRetryCount < 0 or > 100)
    // OUTBOX011 — ReclaimTimeout / LeaseDuration < 30s
    private static void AnalyzeAssignment(OperationAnalysisContext ctx)
    {
        var assignment = (ISimpleAssignmentOperation)ctx.Operation;

        if (assignment.Target is not IPropertyReferenceOperation propRef)
        {
            return;
        }

        var propName = propRef.Property.Name;
        var containingTypeName = propRef.Property.ContainingType?.Name;

        if ((propName == "MaxRetryCount" &&
             containingTypeName is "OutboxDispatcherOptions" or "OutboxRuntimeOptions" or "OutboxOptions") ||
            (propName == "MaxDeliveryRetries" &&
             containingTypeName == "PostgreSqlStorageOptions"))
        {
            var constVal = assignment.Value.ConstantValue;
            if (constVal.HasValue && constVal.Value is int val)
            {
                if (val == 0)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(ZeroMaxRetriesRule, assignment.Syntax.GetLocation()));
                }
                else if (val < 0 || val > 100)
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(InfiniteRetriesRule, assignment.Syntax.GetLocation(), val));
                }
            }
        }
        else if ((propName == "ReclaimTimeout" &&
                  containingTypeName is "OutboxDispatcherOptions" or "OutboxOptions") ||
                 (propName == "LeaseDuration" &&
                  containingTypeName == "PostgreSqlStorageOptions"))
        {
            if (TryGetTimeSpanSeconds(assignment.Value, out var seconds) && seconds < 30.0)
            {
                ctx.ReportDiagnostic(Diagnostic.Create(
                    StaleLeaseTimeoutRule,
                    assignment.Syntax.GetLocation(),
                    seconds));
            }
        }
    }

    private static bool TryGetTimeSpanSeconds(IOperation operation, out double seconds)
    {
        seconds = 0;

        while (operation is IConversionOperation conv)
        {
            operation = conv.Operand;
        }

        if (operation is IInvocationOperation inv &&
            inv.TargetMethod.ContainingType?.Name == "TimeSpan" &&
            inv.TargetMethod.ContainingType.ContainingNamespace?.ToDisplayString() == "System")
        {
            var methodName = inv.TargetMethod.Name;
            if (inv.Arguments.Length == 1 &&
                inv.Arguments[0].Value.ConstantValue is { HasValue: true, Value: not null } constant)
            {
                var num = Convert.ToDouble(constant.Value, CultureInfo.InvariantCulture);
                switch (methodName)
                {
                    case "FromSeconds":
                        seconds = num;
                        return true;
                    case "FromMilliseconds":
                        seconds = num / 1000.0;
                        return true;
                    case "FromMinutes":
                        seconds = num * 60.0;
                        return true;
                    case "FromHours":
                        seconds = num * 3600.0;
                        return true;
                    case "FromDays":
                        seconds = num * 86400.0;
                        return true;
                    case "FromTicks":
                        seconds = num / TimeSpan.TicksPerSecond;
                        return true;
                    case "FromMicroseconds":
                        seconds = num / 1_000_000.0;
                        return true;
                }
            }
        }

        if (operation is IFieldReferenceOperation field &&
            field.Field.Name == "Zero" &&
            field.Field.ContainingType?.Name == "TimeSpan" &&
            field.Field.ContainingType.ContainingNamespace?.ToDisplayString() == "System")
        {
            seconds = 0;
            return true;
        }

        if (operation is IObjectCreationOperation objCreate &&
            objCreate.Type?.Name == "TimeSpan" &&
            objCreate.Type.ContainingNamespace?.ToDisplayString() == "System" &&
            objCreate.Arguments.All(static a => a.Value.ConstantValue.HasValue && a.Value.ConstantValue.Value is not null))
        {
            var vals = objCreate.Arguments
                .Select(static a => Convert.ToDouble(a.Value.ConstantValue.Value, CultureInfo.InvariantCulture))
                .ToArray();

            switch (vals.Length)
            {
                case 0:
                    seconds = 0;
                    return true;
                case 1:
                    seconds = vals[0] / TimeSpan.TicksPerSecond;
                    return true;
                case 3:
                    seconds = (vals[0] * 3600.0) + (vals[1] * 60.0) + vals[2];
                    return true;
                case 4:
                    seconds = (vals[0] * 86400.0) + (vals[1] * 3600.0) + (vals[2] * 60.0) + vals[3];
                    return true;
                case 5:
                    seconds = (vals[0] * 86400.0) + (vals[1] * 3600.0) + (vals[2] * 60.0) + vals[3] + (vals[4] / 1000.0);
                    return true;
            }
        }

        return false;
    }

    private static void InitializeJsonSerializerContextCompilationAnalysis(CompilationStartAnalysisContext startContext)
    {
        var jsonContexts = new ConcurrentBag<INamedTypeSymbol>();
        var usesBinarySerializer = 0;

        startContext.RegisterSyntaxNodeAction(
            ctx =>
            {
                var invocation = (InvocationExpressionSyntax)ctx.Node;
                var calledName = invocation.Expression switch
                {
                    MemberAccessExpressionSyntax m => m.Name.Identifier.Text,
                    IdentifierNameSyntax id => id.Identifier.Text,
                    _ => null
                };

                if (calledName is "UseProtobufSerializer" or "UseMessagePackSerializer")
                {
                    Interlocked.Exchange(ref usesBinarySerializer, 1);
                }
            },
            SyntaxKind.InvocationExpression);

        startContext.RegisterSymbolAction(
            ctx =>
            {
                var namedType = (INamedTypeSymbol)ctx.Symbol;
                if (InheritsFromJsonSerializerContext(namedType))
                {
                    jsonContexts.Add(namedType);
                }
            },
            SymbolKind.NamedType);

        startContext.RegisterCompilationEndAction(endCtx =>
        {
            if (Volatile.Read(ref usesBinarySerializer) == 1 || jsonContexts.IsEmpty)
            {
                return;
            }

            var registeredTypes = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
            INamedTypeSymbol? fallbackContext = null;

            foreach (var contextType in jsonContexts)
            {
                fallbackContext ??= contextType;
                foreach (var attr in contextType.GetAttributes())
                {
                    if (attr.AttributeClass?.Name == "JsonSerializableAttribute" &&
                        attr.ConstructorArguments.Length > 0 &&
                        attr.ConstructorArguments[0].Value is ITypeSymbol serializableType)
                    {
                        registeredTypes.Add(serializableType);
                    }
                }
            }

            var outboxMessageTypes = new List<INamedTypeSymbol>();
            CollectSourceOutboxMessageTypes(endCtx.Compilation.Assembly.GlobalNamespace, outboxMessageTypes, endCtx.CancellationToken);

            foreach (var messageType in outboxMessageTypes)
            {
                if (!registeredTypes.Contains(messageType))
                {
                    var location = messageType.Locations.FirstOrDefault(static l => l.IsInSource)
                        ?? fallbackContext?.Locations.FirstOrDefault()
                        ?? Location.None;

                    endCtx.ReportDiagnostic(Diagnostic.Create(
                        MissingJsonSerializableRule,
                        location,
                        messageType.Name));
                }
            }
        });
    }

    private static void CollectSourceOutboxMessageTypes(
        INamespaceSymbol rootNamespace,
        List<INamedTypeSymbol> results,
        CancellationToken ct)
    {
        var nsStack = new Stack<INamespaceSymbol>();
        nsStack.Push(rootNamespace);

        while (nsStack.Count > 0)
        {
            ct.ThrowIfCancellationRequested();
            var currentNs = nsStack.Pop();
            foreach (var member in currentNs.GetMembers())
            {
                if (member is INamespaceSymbol nestedNs)
                {
                    nsStack.Push(nestedNs);
                }
                else if (member is INamedTypeSymbol typeSymbol)
                {
                    CollectTypeAndNestedOutboxMessages(typeSymbol, results);
                }
            }
        }
    }

    private static void CollectTypeAndNestedOutboxMessages(
        INamedTypeSymbol typeSymbol,
        List<INamedTypeSymbol> results)
    {
        var hasOutboxMessageAttr = typeSymbol.GetAttributes().Any(static attr =>
            attr.AttributeClass?.Name is "OutboxMessageAttribute" or "OutboxMessage");

        if (hasOutboxMessageAttr)
        {
            results.Add(typeSymbol);
        }

        foreach (var nestedType in typeSymbol.GetTypeMembers())
        {
            CollectTypeAndNestedOutboxMessages(nestedType, results);
        }
    }

    private static bool InheritsFromJsonSerializerContext(INamedTypeSymbol typeSymbol)
    {
        for (var cur = typeSymbol.BaseType; cur is not null; cur = cur.BaseType)
        {
            if (cur.Name == "JsonSerializerContext" &&
                cur.ContainingNamespace?.ToDisplayString() == "System.Text.Json.Serialization")
            {
                return true;
            }
        }

        return false;
    }

    private static void AnalyzeBrokerPublisherDefaultReturn(SyntaxNodeAnalysisContext ctx)
    {
        var methodDecl = (MethodDeclarationSyntax)ctx.Node;
        if (ctx.SemanticModel.GetDeclaredSymbol(methodDecl, ctx.CancellationToken) is not IMethodSymbol { IsAbstract: false } publishMethod)
        {
            return;
        }

        var typeSymbol = publishMethod.ContainingType;
        if (typeSymbol is null)
        {
            return;
        }

        var implementsPublisher = typeSymbol.AllInterfaces.Any(static i =>
            i.Name == "IBrokerPublisher" &&
            i.ContainingNamespace?.ToDisplayString() == "EricksonLopez.Outbox");

        if (!implementsPublisher)
        {
            return;
        }

        var isPublishRawAsync = publishMethod.Name == "PublishRawAsync" ||
            publishMethod.ExplicitInterfaceImplementations.Any(static e => e.Name == "PublishRawAsync");

        if (!isPublishRawAsync)
        {
            return;
        }

        var semanticModel = ctx.SemanticModel;

        if (methodDecl.ExpressionBody is not null &&
            IsInvalidDispatchResultReturnExpression(methodDecl.ExpressionBody.Expression, semanticModel, ctx.CancellationToken))
        {
            ctx.ReportDiagnostic(Diagnostic.Create(
                DefaultDispatchResultRule,
                methodDecl.ExpressionBody.GetLocation(),
                typeSymbol.Name));
        }

        if (methodDecl.Body is not null)
        {
            foreach (var ret in EnumerateTopLevelReturns(methodDecl.Body))
            {
                if (ret.Expression is not null &&
                    IsInvalidDispatchResultReturnExpression(ret.Expression, semanticModel, ctx.CancellationToken))
                {
                    ctx.ReportDiagnostic(Diagnostic.Create(
                        DefaultDispatchResultRule,
                        ret.GetLocation(),
                        typeSymbol.Name));
                }
            }
        }
    }

    private static IEnumerable<ReturnStatementSyntax> EnumerateTopLevelReturns(SyntaxNode body)
    {
        var stack = new Stack<SyntaxNode>();
        stack.Push(body);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current is LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
            {
                continue;
            }

            if (current is ReturnStatementSyntax ret)
            {
                yield return ret;
                continue;
            }

            foreach (var child in current.ChildNodes())
            {
                stack.Push(child);
            }
        }
    }

    private static bool IsInvalidDispatchResultReturnExpression(
        ExpressionSyntax? expr,
        SemanticModel? semanticModel,
        CancellationToken ct)
    {
        while (expr is ParenthesizedExpressionSyntax or AwaitExpressionSyntax or CastExpressionSyntax or PostfixUnaryExpressionSyntax)
        {
            if (expr is ParenthesizedExpressionSyntax paren)
            {
                expr = paren.Expression;
            }
            else if (expr is AwaitExpressionSyntax awaitExpr)
            {
                expr = awaitExpr.Expression;
            }
            else if (expr is CastExpressionSyntax cast)
            {
                expr = cast.Expression;
            }
            else if (expr is PostfixUnaryExpressionSyntax postfix)
            {
                expr = postfix.Operand;
            }
        }

        if (expr is null)
        {
            return false;
        }

        if (expr is LiteralExpressionSyntax lit && lit.IsKind(SyntaxKind.DefaultLiteralExpression))
        {
            return true;
        }

        if (expr is DefaultExpressionSyntax)
        {
            return true;
        }

        if (expr is ConditionalExpressionSyntax conditional)
        {
            return IsInvalidDispatchResultReturnExpression(conditional.WhenTrue, semanticModel, ct) ||
                   IsInvalidDispatchResultReturnExpression(conditional.WhenFalse, semanticModel, ct);
        }

        if (expr is BaseObjectCreationExpressionSyntax creation)
        {
            var argCount = creation.ArgumentList?.Arguments.Count ?? 0;
            var hasInitializer = creation.Initializer is { Expressions.Count: > 0 };

            if (argCount == 0 && !hasInitializer)
            {
                var createdTypeName = creation is ObjectCreationExpressionSyntax explicitCreation
                    ? GetRightmostIdentifierName(explicitCreation.Type)
                    : semanticModel?.GetTypeInfo(creation, ct).Type?.Name;

                return string.Equals(createdTypeName, "DispatchResult", StringComparison.Ordinal);
            }

            if (argCount == 1 && creation.ArgumentList is not null)
            {
                var wrapperName = creation is ObjectCreationExpressionSyntax explicitWrapper
                    ? GetRightmostIdentifierName(explicitWrapper.Type)
                    : semanticModel?.GetTypeInfo(creation, ct).Type?.Name;

                if (wrapperName is "ValueTask" or "Task")
                {
                    return IsInvalidDispatchResultReturnExpression(creation.ArgumentList.Arguments[0].Expression, semanticModel, ct);
                }
            }
        }

        if (expr is InvocationExpressionSyntax invocation &&
            invocation.ArgumentList.Arguments.Count == 1)
        {
            var methodName = invocation.Expression switch
            {
                MemberAccessExpressionSyntax ma => GetRightmostIdentifierName(ma.Name),
                SimpleNameSyntax sn => sn.Identifier.Text,
                _ => null
            };

            if (methodName == "FromResult")
            {
                return IsInvalidDispatchResultReturnExpression(invocation.ArgumentList.Arguments[0].Expression, semanticModel, ct);
            }
        }

        return false;
    }

    private static string? GetRightmostIdentifierName(TypeSyntax typeSyntax) =>
        typeSyntax switch
        {
            SimpleNameSyntax simple => simple.Identifier.Text,
            QualifiedNameSyntax qualified => qualified.Right.Identifier.Text,
            AliasQualifiedNameSyntax aliasQualified => aliasQualified.Name.Identifier.Text,
            _ => null
        };
}
