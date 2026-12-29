// Copyright © Erickson Lopez. MIT License.
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Analyzers;

public sealed class ForensicAnalyzerRegressionTests
{
    [Fact]
    public async Task MissingAliasCodeFix_TargetsMessageClassInsteadOfCallerServiceClass()
    {
        var source = @"
namespace EricksonLopez.Outbox {
    public interface IOutbox<T> { void StoreAsync<TMsg>(); }
}
namespace Test {
    public class MyOrderMessage { public System.Guid Id { get; set; } }
    public class OrderApplicationService {
        public void DoWork(EricksonLopez.Outbox.IOutbox<object> outbox) {
            outbox.StoreAsync<MyOrderMessage>();
        }
    }
}";
        using var workspace = new AdhocWorkspace();
        var project = workspace.AddProject("TestProj", LanguageNames.CSharp)
            .WithCompilationOptions(new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));

        var doc = project.AddDocument("Test.cs", source);
        var comp = await doc.Project.GetCompilationAsync();
        var diags = await comp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer())).GetAnalyzerDiagnosticsAsync();
        var diag = diags.First(d => d.Id == "OUTBOX002");

        var actions = new List<CodeAction>();
        var provider = new OutboxMissingAliasCodeFixProvider();
        await provider.RegisterCodeFixesAsync(new CodeFixContext(doc, diag, (a, _) => actions.Add(a), CancellationToken.None));

        var op = (await actions[0].GetOperationsAsync(CancellationToken.None)).OfType<ApplyChangesOperation>().Single();
        var newCode = (await op.ChangedSolution.GetDocument(doc.Id)!.GetTextAsync()).ToString();

        newCode.Should().Contain("OutboxMessage(\"my.order.message\")]", "CodeFix must annotate MyOrderMessage, NEVER the caller class OrderApplicationService");
        newCode.Should().NotContain("order.application.service");
        newCode.Should().NotContain("order-application-service");
    }
}
