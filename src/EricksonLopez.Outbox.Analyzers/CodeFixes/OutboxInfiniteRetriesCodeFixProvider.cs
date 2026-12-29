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
/// Provides a code fix provider for OUTBOX004 that replaces non-positive or excessive retry attempts with a default count.
/// </summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(OutboxInfiniteRetriesCodeFixProvider)), Shared]
public sealed class OutboxInfiniteRetriesCodeFixProvider : CodeFixProvider
{
    private const string Title = "Set MaxAttempts to 3";

    /// <inheritdoc/>
    public override ImmutableArray<string> FixableDiagnosticIds =>
        ImmutableArray.Create(OutboxMessageAnalyzer.InfiniteRetriesRule.Id);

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
        var tokenParent = root.FindToken(diagnosticSpan.Start).Parent;
        if (tokenParent is null)
        {
            return;
        }

        var argument = tokenParent.AncestorsAndSelf().OfType<ArgumentSyntax>().FirstOrDefault();
        if (argument is not null)
        {
            context.RegisterCodeFix(
                CodeAction.Create(
                    title: Title,
                    createChangedDocument: ct => SetArgumentMaxAttemptsToDefaultAsync(context.Document, argument, ct),
                    equivalenceKey: Title),
                diagnostic);
            return;
        }

        var assignment = tokenParent.AncestorsAndSelf().OfType<AssignmentExpressionSyntax>().FirstOrDefault();
        if (assignment is not null)
        {
            context.RegisterCodeFix(
                CodeAction.Create(
                    title: Title,
                    createChangedDocument: ct => SetAssignmentMaxAttemptsToDefaultAsync(context.Document, assignment, ct),
                    equivalenceKey: Title),
                diagnostic);
        }
    }

    private static async Task<Document> SetArgumentMaxAttemptsToDefaultAsync(
        Document document,
        ArgumentSyntax argument,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;
        var literal = SyntaxFactory.LiteralExpression(
            SyntaxKind.NumericLiteralExpression,
            SyntaxFactory.Literal(3));

        var newArgument = argument.WithExpression(literal);
        var newRoot = root.ReplaceNode(argument, newArgument);
        return document.WithSyntaxRoot(newRoot);
    }

    private static async Task<Document> SetAssignmentMaxAttemptsToDefaultAsync(
        Document document,
        AssignmentExpressionSyntax assignment,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;
        var literal = SyntaxFactory.LiteralExpression(
            SyntaxKind.NumericLiteralExpression,
            SyntaxFactory.Literal(3));

        var newAssignment = assignment.WithRight(literal);
        var newRoot = root.ReplaceNode(assignment, newAssignment);
        return document.WithSyntaxRoot(newRoot);
    }
}
