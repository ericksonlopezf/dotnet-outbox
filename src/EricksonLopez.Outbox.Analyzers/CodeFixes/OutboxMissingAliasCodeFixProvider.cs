// Copyright © Erickson Lopez. MIT License.
using System.Collections.Immutable;
using System.Composition;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace EricksonLopez.Outbox.Analyzers;

/// <summary>
/// Provides a code fix provider for OUTBOX002 that generates a stable <c>[OutboxMessage]</c> attribute from the class name.
/// </summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(OutboxMissingAliasCodeFixProvider)), Shared]
public sealed class OutboxMissingAliasCodeFixProvider : CodeFixProvider
{
    private const string Title = "Add stable [OutboxMessage] alias";

    /// <inheritdoc/>
    public override ImmutableArray<string> FixableDiagnosticIds =>
        ImmutableArray.Create(OutboxMessageAnalyzer.MissingAliasRule.Id);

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

        var target = await ResolveTargetMessageTypeAsync(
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
                createChangedSolution: ct => AddOutboxMessageAttributeAsync(targetDocument, typeDecl, ct),
                equivalenceKey: Title),
            diagnostic);
    }

    internal static async Task<(Document TargetDocument, TypeDeclarationSyntax TypeDecl)?> ResolveTargetMessageTypeAsync(
        Document contextDocument,
        Diagnostic diagnostic,
        CancellationToken ct)
    {
        var solution = contextDocument.Project.Solution;
        var diagDoc = (diagnostic.Location.SourceTree is not null
            ? solution.GetDocument(diagnostic.Location.SourceTree)
            : null) ?? contextDocument;

        var root = await diagDoc.GetSyntaxRootAsync(ct).ConfigureAwait(false);
        if (root is null)
        {
            return null;
        }

        var diagnosticSpan = diagnostic.Location.SourceSpan;
        var tokenParent = root.FindToken(diagnosticSpan.Start).Parent;
        if (tokenParent is null)
        {
            return null;
        }

        // If the diagnostic points to a call site (StoreAsync<TMsg> / Publish<TMsg>), resolve TMsg's declaration
        var invocation = tokenParent.AncestorsAndSelf().OfType<InvocationExpressionSyntax>().FirstOrDefault();
        if (invocation is not null)
        {
            var semanticModel = await diagDoc.GetSemanticModelAsync(ct).ConfigureAwait(false);
            if (semanticModel?.GetSymbolInfo(invocation, ct).Symbol is IMethodSymbol method)
            {
                if (method.TypeArguments.FirstOrDefault() is INamedTypeSymbol targetType)
                {
                    var declRef = targetType.DeclaringSyntaxReferences.FirstOrDefault();
                    if (declRef is null)
                    {
                        return null;
                    }

                    var targetDoc = solution.GetDocument(declRef.SyntaxTree);
                    var declNode = await declRef.GetSyntaxAsync(ct).ConfigureAwait(false);
                    if (targetDoc is not null && declNode is TypeDeclarationSyntax resolvedTypeDecl)
                    {
                        return (targetDoc, resolvedTypeDecl);
                    }
                }
            }

            return null;
        }

        var typeDecl = tokenParent.AncestorsAndSelf().OfType<TypeDeclarationSyntax>().FirstOrDefault();
        return typeDecl is not null ? (diagDoc, typeDecl) : null;
    }

    private static async Task<Solution> AddOutboxMessageAttributeAsync(
        Document document,
        TypeDeclarationSyntax typeDecl,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;

        var typeName = typeDecl.Identifier.Text;
        var alias = ToKebabCase(typeName);

        var attribute = SyntaxFactory.Attribute(
            SyntaxFactory.ParseName("EricksonLopez.Outbox.Contracts.OutboxMessage"),
            SyntaxFactory.AttributeArgumentList(
                SyntaxFactory.SeparatedList(new[]
                {
                    SyntaxFactory.AttributeArgument(
                        SyntaxFactory.LiteralExpression(
                            SyntaxKind.StringLiteralExpression,
                            SyntaxFactory.Literal(alias)))
                })));

        var attributeList = SyntaxFactory.AttributeList(
            SyntaxFactory.SeparatedList(new[] { attribute }));

        var newTypeDecl = typeDecl.AddAttributeLists(attributeList);
        var newRoot = root.ReplaceNode(typeDecl, newTypeDecl);
        return document.WithSyntaxRoot(newRoot).Project.Solution;
    }

    internal static string ToKebabCase(string input)
    {
        var result = new StringBuilder();
        for (var i = 0; i < input.Length; i++)
        {
            if (i > 0 && char.IsUpper(input[i]))
            {
                result.Append('.');
            }

            result.Append(char.ToLowerInvariant(input[i]));
        }

        return result.ToString();
    }
}
