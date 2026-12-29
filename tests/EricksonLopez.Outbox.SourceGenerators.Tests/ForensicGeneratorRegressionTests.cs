// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Text;
using AwesomeAssertions;
using EricksonLopez.Outbox.SourceGenerators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace EricksonLopez.Outbox.Tests.SourceGenerators;

public sealed class ForensicGeneratorRegressionTests
{
    [Fact]
    public void Generator_NestedTypeAndQuotedAlias_ProducesCompilableCSharpAndPreservesIncrementalCache()
    {
        var tree1 = CSharpSyntaxTree.ParseText(@"
using System;
namespace EricksonLopez.Outbox.Contracts
{
    [AttributeUsage(AttributeTargets.Class | AttributeTargets.Struct)]
    public sealed class OutboxMessageAttribute : Attribute
    {
        public string Alias { get; }
        public OutboxMessageAttribute(string alias) { Alias = alias; }
    }
}
namespace TestNamespace
{
    public static class Outer
    {
        [EricksonLopez.Outbox.Contracts.OutboxMessage(""orders.nested.v1"")]
        public sealed record Inner(Guid Id);
    }
}");
        var tree2 = CSharpSyntaxTree.ParseText("namespace TestNamespace { public class UnrelatedService { public int X => 1; } }");

        var refs = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
            .Select(a => MetadataReference.CreateFromFile(a.Location))
            .ToList();

        var compilation1 = CSharpCompilation.Create(
            "ConsumerApp",
            new[] { tree1, tree2 },
            refs,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        var generator = new OutboxTypeMappingGenerator().AsSourceGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: new[] { generator },
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

        driver = driver.RunGeneratorsAndUpdateCompilation(compilation1, out var outputComp1, out var genDiags1);
        genDiags1.Should().BeEmpty();

        var extTree = driver.GetRunResult().GeneratedTrees.Single(t => t.FilePath.EndsWith("OutboxRegistrationExtensions.g.cs", StringComparison.Ordinal));
        var extSource = extTree.GetText().ToString();
        extSource.Should().NotContain("typeof(TestNamespace.Outer+Inner)", "C# typeof() must use '.' for nested types, never CLR '+' reflection syntax");
        extSource.Should().Contain("typeof(global::TestNamespace.Outer.Inner)");

        // Edit unrelated syntax tree -> incremental generator output step MUST be Cached, not Modified!
        var tree2Edited = CSharpSyntaxTree.ParseText("namespace TestNamespace { public class UnrelatedService { public int X => 2; } }");
        var compilation2 = compilation1.ReplaceSyntaxTree(tree2, tree2Edited);
        driver = driver.RunGenerators(compilation2);
        var result2 = driver.GetRunResult().Results.Single();
        var outputReasons = result2.TrackedOutputSteps.Values.SelectMany(v => v).SelectMany(s => s.Outputs).Select(o => o.Reason).ToList();
        outputReasons.Should().AllBeEquivalentTo(IncrementalStepRunReason.Cached, "editing an unrelated class must not invalidate Roslyn incremental generator cache");
    }
}
