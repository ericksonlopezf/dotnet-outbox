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
/// Provides a code fix provider for OUTBOX005 that configures source-generated types and serialization in OutboxOptions setup.
/// </summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(OutboxMissingSerializerCodeFixProvider)), Shared]
public sealed class OutboxMissingSerializerCodeFixProvider : CodeFixProvider
{
    private const string Title = "Add .UseGeneratedTypes()";

    /// <inheritdoc/>
    public override ImmutableArray<string> FixableDiagnosticIds =>
        ImmutableArray.Create(OutboxMessageAnalyzer.SerializationConfigRule.Id);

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
        var invocation = root.FindToken(diagnosticSpan.Start)
            .Parent?
            .AncestorsAndSelf()
            .OfType<InvocationExpressionSyntax>()
            .FirstOrDefault();

        if (invocation is null)
        {
            return;
        }

        context.RegisterCodeFix(
            CodeAction.Create(
                title: Title,
                createChangedDocument: ct => AddSerializerConfigAsync(context.Document, invocation, ct),
                equivalenceKey: Title),
            diagnostic);
    }

    private static async Task<Document> AddSerializerConfigAsync(
        Document document,
        InvocationExpressionSyntax invocation,
        CancellationToken ct)
    {
        var root = (await document.GetSyntaxRootAsync(ct).ConfigureAwait(false))!;

        var args = invocation.ArgumentList.Arguments;
        if (args.Count == 0)
        {
            return document;
        }

        var lambdaArg = args[0].Expression;
        var paramName = "opts";
        var serializerInvocation = CreateUseGeneratedTypesStatement(paramName);

        LambdaExpressionSyntax? newLambda = null;

        if (lambdaArg is SimpleLambdaExpressionSyntax simpleLambda)
        {
            paramName = simpleLambda.Parameter.Identifier.Text;
            serializerInvocation = CreateUseGeneratedTypesStatement(paramName);

            if (simpleLambda.Block is not null)
            {
                var newBlock = simpleLambda.Block.AddStatements(serializerInvocation);
                newLambda = simpleLambda.WithBlock(newBlock);
            }
            else if (simpleLambda.ExpressionBody is not null)
            {
                var newBlock = SyntaxFactory.Block(
                    SyntaxFactory.ExpressionStatement(simpleLambda.ExpressionBody),
                    serializerInvocation);
                newLambda = simpleLambda.WithExpressionBody(null).WithBlock(newBlock);
            }
        }
        else if (lambdaArg is ParenthesizedLambdaExpressionSyntax parenLambda)
        {
            if (parenLambda.ParameterList.Parameters.Count > 0)
            {
                paramName = parenLambda.ParameterList.Parameters[0].Identifier.Text;
                serializerInvocation = CreateUseGeneratedTypesStatement(paramName);
            }

            if (parenLambda.Block is not null)
            {
                var newBlock = parenLambda.Block.AddStatements(serializerInvocation);
                newLambda = parenLambda.WithBlock(newBlock);
            }
            else if (parenLambda.ExpressionBody is not null)
            {
                var newBlock = SyntaxFactory.Block(
                    SyntaxFactory.ExpressionStatement(parenLambda.ExpressionBody),
                    serializerInvocation);
                newLambda = parenLambda.WithExpressionBody(null).WithBlock(newBlock);
            }
        }

        if (newLambda is not null)
        {
            var newRoot = root.ReplaceNode(lambdaArg, newLambda);
            return document.WithSyntaxRoot(newRoot);
        }

        return document;
    }

    private static ExpressionStatementSyntax CreateUseGeneratedTypesStatement(string paramName) =>
        SyntaxFactory.ExpressionStatement(
            SyntaxFactory.InvocationExpression(
                SyntaxFactory.MemberAccessExpression(
                    SyntaxKind.SimpleMemberAccessExpression,
                    SyntaxFactory.IdentifierName(paramName),
                    SyntaxFactory.IdentifierName("UseGeneratedTypes"))));
}
