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
/// Provides a code fix provider for OUTBOX001 that adds a missing <c>Guid Id</c> property to message types.
/// </summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(OutboxMissingIdCodeFixProvider)), Shared]
public sealed class OutboxMissingIdCodeFixProvider : CodeFixProvider
{
    private const string Title = "Add 'Guid Id' property";

    /// <inheritdoc/>
    public override ImmutableArray<string> FixableDiagnosticIds =>
        ImmutableArray.Create(OutboxMessageAnalyzer.MissingIdRule.Id);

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

        var target = await OutboxMissingAliasCodeFixProvider.ResolveTargetMessageTypeAsync(
            context.Document,
            diagnostic,
            context.CancellationToken).ConfigureAwait(false);

        if (target is null)
        {
            return;
        }

        var (targetDocument, typeDecl) = target.Value;

        context.RegisterCodeFix(
            CodeAction.Create(
                title: Title,
                createChangedSolution: ct => AddGuidIdPropertyAsync(targetDocument, typeDecl, ct),
                equivalenceKey: Title),
            diagnostic);
    }

    private static async Task<Solution> AddGuidIdPropertyAsync(
        Document document,
        TypeDeclarationSyntax typeDecl,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;
        var idProperty = SyntaxFactory.ParseMemberDeclaration("    public Guid Id { get; } = Guid.NewGuid();\r\n")!;

        TypeDeclarationSyntax newTypeDecl;
        if (typeDecl is RecordDeclarationSyntax recordDecl && recordDecl.OpenBraceToken.IsKind(SyntaxKind.None))
        {
            newTypeDecl = recordDecl
                .WithSemicolonToken(default)
                .WithOpenBraceToken(SyntaxFactory.Token(SyntaxKind.OpenBraceToken))
                .WithMembers(SyntaxFactory.SingletonList(idProperty))
                .WithCloseBraceToken(SyntaxFactory.Token(SyntaxKind.CloseBraceToken));
        }
        else
        {
            var openBrace = typeDecl.OpenBraceToken;
            var normalizedDecl = openBrace.TrailingTrivia.Any(SyntaxKind.EndOfLineTrivia)
                ? typeDecl
                : typeDecl.WithOpenBraceToken(openBrace.WithTrailingTrivia(SyntaxFactory.CarriageReturnLineFeed));
            newTypeDecl = normalizedDecl.WithMembers(normalizedDecl.Members.Insert(0, idProperty));
        }

        var newRoot = root.ReplaceNode(typeDecl, newTypeDecl);
        return document.WithSyntaxRoot(newRoot).Project.Solution;
    }
}
