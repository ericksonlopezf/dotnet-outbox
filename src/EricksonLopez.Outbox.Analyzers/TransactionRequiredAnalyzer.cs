// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace EricksonLopez.Outbox.Analyzers;

/// <summary>
/// Provides a Roslyn diagnostic analyzer that ensures message store calls from the fluent builder are associated with a transaction.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class TransactionRequiredAnalyzer : DiagnosticAnalyzer
{
    /// <summary>
    /// Defines the diagnostic identifier for missing transaction calls in builder chains.
    /// </summary>
    public const string DiagnosticId = "OUTBOX010";

    private static readonly DiagnosticDescriptor Rule = new(
        id: DiagnosticId,
        title: "StoreAsync called without a transaction in the fluent builder",
        messageFormat: "The outbox message is being saved without a transaction. You must call .WithTransaction(...) before .StoreAsync().",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "The Transactional Outbox pattern requires messages to be saved within the same database transaction as the business data. Calling StoreAsync() on the builder without first calling WithTransaction() will throw at runtime.",
        helpLinkUri: "https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#outbox010");

    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => ImmutableArray.Create(Rule);

    /// <inheritdoc/>
    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();

        context.RegisterSyntaxNodeAction(AnalyzeStoreAsyncCall, SyntaxKind.InvocationExpression);
    }

    private static void AnalyzeStoreAsyncCall(SyntaxNodeAnalysisContext context)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;

        if (invocation.Expression is not MemberAccessExpressionSyntax memberAccess)
        {
            return;
        }

        if (memberAccess.Name.Identifier.Text != "StoreAsync")
        {
            return;
        }

        if (context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol is not IMethodSymbol methodSymbol)
        {
            return;
        }

        var isBuilderStoreAsync = methodSymbol.ContainingType.Name == "OutboxMessageBuilder" &&
                                  methodSymbol.ContainingType.ContainingNamespace?.ToDisplayString().StartsWith("EricksonLopez.Outbox", StringComparison.Ordinal) == true;

        if (!isBuilderStoreAsync)
        {
            return;
        }

        if (ChainContainsTransactionConfiguration(memberAccess.Expression, out var rootReceiver))
        {
            return;
        }

        if (rootReceiver is IdentifierNameSyntax identifier &&
            HasPriorTransactionConfigurationOnSymbol(invocation, identifier, context.SemanticModel, context.CancellationToken))
        {
            return;
        }

        context.ReportDiagnostic(Diagnostic.Create(Rule, memberAccess.Name.GetLocation()));
    }

    private static bool ChainContainsTransactionConfiguration(ExpressionSyntax startExpr, out ExpressionSyntax rootReceiver)
    {
        var currentExpr = startExpr;
        while (currentExpr is not null)
        {
            if (currentExpr is ParenthesizedExpressionSyntax paren)
            {
                currentExpr = paren.Expression;
                continue;
            }

            if (currentExpr is InvocationExpressionSyntax chainInvocation)
            {
                if (chainInvocation.Expression is MemberAccessExpressionSyntax chainMemberAccess)
                {
                    if (chainMemberAccess.Name.Identifier.Text is "WithTransaction" or "WithAmbientTransaction")
                    {
                        rootReceiver = chainMemberAccess.Expression;
                        return true;
                    }

                    currentExpr = chainMemberAccess.Expression;
                }
                else
                {
                    break;
                }
            }
            else if (currentExpr is MemberAccessExpressionSyntax plainMemberAccess)
            {
                currentExpr = plainMemberAccess.Expression;
            }
            else
            {
                break;
            }
        }

        rootReceiver = currentExpr!;
        return false;
    }

    private static bool HasPriorTransactionConfigurationOnSymbol(
        InvocationExpressionSyntax storeInvocation,
        IdentifierNameSyntax identifier,
        SemanticModel semanticModel,
        CancellationToken ct)
    {
        var symbol = semanticModel.GetSymbolInfo(identifier, ct).Symbol;
        if (symbol is not (ILocalSymbol or IParameterSymbol))
        {
            return false;
        }

        var enclosingRoot = storeInvocation.Ancestors().FirstOrDefault(static n =>
            n is BaseMethodDeclarationSyntax or LocalFunctionStatementSyntax or AnonymousFunctionExpressionSyntax)
            ?? storeInvocation.SyntaxTree.GetRoot(ct);

        var storePosition = storeInvocation.SpanStart;

        foreach (var node in enclosingRoot.DescendantNodes())
        {
            if (node.SpanStart >= storePosition)
            {
                continue;
            }

            switch (node)
            {
                case VariableDeclaratorSyntax { Initializer.Value: not null } declarator
                    when SymbolEqualityComparer.Default.Equals(semanticModel.GetDeclaredSymbol(declarator, ct), symbol):
                    {
                        if (ChainContainsTransactionConfiguration(declarator.Initializer.Value, out _))
                        {
                            return true;
                        }

                        break;
                    }

                case AssignmentExpressionSyntax { Right: not null } assignment:
                    {
                        var leftSymbol = semanticModel.GetSymbolInfo(assignment.Left, ct).Symbol;
                        if (SymbolEqualityComparer.Default.Equals(leftSymbol, symbol) &&
                            ChainContainsTransactionConfiguration(assignment.Right, out _))
                        {
                            return true;
                        }

                        break;
                    }

                case InvocationExpressionSyntax priorInv
                    when priorInv.Expression is MemberAccessExpressionSyntax priorMa &&
                         priorMa.Name.Identifier.Text is "WithTransaction" or "WithAmbientTransaction":
                    {
                        var receiver = OutboxMessageAnalyzer.UnwrapFluentReceiver(priorMa.Expression);
                        if (receiver is IdentifierNameSyntax receiverId &&
                            SymbolEqualityComparer.Default.Equals(semanticModel.GetSymbolInfo(receiverId, ct).Symbol, symbol))
                        {
                            return true;
                        }

                        break;
                    }
            }
        }

        return false;
    }
}
