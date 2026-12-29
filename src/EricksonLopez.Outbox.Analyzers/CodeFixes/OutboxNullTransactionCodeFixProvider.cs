// Copyright © Erickson Lopez. MIT License.
using System.Collections.Immutable;
using System.Composition;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace EricksonLopez.Outbox.Analyzers;

/// <summary>
/// Provides a code fix provider for OUTBOX007 that replaces a null or default transaction argument with a transaction identifier.
/// </summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(OutboxNullTransactionCodeFixProvider)), Shared]
public sealed class OutboxNullTransactionCodeFixProvider : CodeFixProvider
{
    private const string Title = "Provide a transaction context";

    /// <inheritdoc/>
    public override ImmutableArray<string> FixableDiagnosticIds =>
        ImmutableArray.Create(OutboxMessageAnalyzer.NullTransactionRule.Id);

    /// <inheritdoc/>
    public override FixAllProvider GetFixAllProvider() =>
        WellKnownFixAllProviders.BatchFixer;

    /// <inheritdoc/>
    public override async Task RegisterCodeFixesAsync(CodeFixContext context)
    {
        var diagnostic = context.Diagnostics[0];
        if (diagnostic.Location == Location.None || !diagnostic.Location.IsInSource)
        {
            return;
        }

        var root = await context.Document.GetSyntaxRootAsync(context.CancellationToken).ConfigureAwait(false);
        if (root is null)
        {
            return;
        }

        var diagnosticSpan = diagnostic.Location.SourceSpan;
        var argument = root.FindToken(diagnosticSpan.Start)
            .Parent?
            .AncestorsAndSelf()
            .OfType<ArgumentSyntax>()
            .FirstOrDefault();

        if (argument is null)
        {
            return;
        }

        context.RegisterCodeFix(
            CodeAction.Create(
                title: Title,
                createChangedDocument: ct => ReplaceNullWithTransactionAsync(context.Document, argument, ct),
                equivalenceKey: Title),
            diagnostic);
    }

    private static async Task<Document> ReplaceNullWithTransactionAsync(
        Document document,
        ArgumentSyntax argument,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;
        var semanticModel = await document.GetSemanticModelAsync(ct).ConfigureAwait(false);

        ExpressionSyntax replacementExpr;
        var inScopeTx = semanticModel?
            .LookupSymbols(argument.SpanStart)
            .FirstOrDefault(static s =>
                s switch
                {
                    ILocalSymbol local => local.Type.Name == "IOutboxTransactionContext",
                    IParameterSymbol param => param.Type.Name == "IOutboxTransactionContext",
                    _ => false
                });

        if (inScopeTx is not null)
        {
            replacementExpr = SyntaxFactory.IdentifierName(inScopeTx.Name);
        }
        else
        {
            replacementExpr = SyntaxFactory.IdentifierName("transactionContext")
                .WithTrailingTrivia(SyntaxFactory.Comment("/* TODO: Provide IOutboxTransactionContext */ "));
        }

        var newArgument = argument.WithExpression(replacementExpr);
        var newRoot = root.ReplaceNode(argument, newArgument);
        return document.WithSyntaxRoot(newRoot);
    }
}
