// Copyright © Erickson Lopez. MIT License.
using System;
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
using Microsoft.CodeAnalysis.Text;
using Xunit;

namespace EricksonLopez.Outbox.Tests.Analyzers;

public sealed class OutboxAnalyzerMutationKillTests
{
    private const string CommonStubs = @"
using System;
using System.Threading;
using System.Threading.Tasks;

namespace System.Text.Json.Serialization {
    public abstract class JsonSerializerContext {}
    [AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]
    public class JsonSerializableAttribute : Attribute {
        public JsonSerializableAttribute(Type type) {}
    }
}
namespace EricksonLopez.Outbox.Contracts {
    public class OutboxMessageAttribute : Attribute {
        public OutboxMessageAttribute() {}
        public OutboxMessageAttribute(string alias) {}
    }
}
namespace EricksonLopez.Outbox {
    public interface IOutboxTransactionContext {}
    public interface IOutboxTransactionContextAccessor {}
    public interface IOutboxMessageBuilder {
        IOutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx);
        IOutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc);
        IOutboxMessageBuilder WithHeader(string k, string v);
        ValueTask StoreAsync(CancellationToken ct = default);
    }
    public class OutboxMessageBuilder<T> : IOutboxMessageBuilder {
        public OutboxMessageBuilder<T> WithTransaction(IOutboxTransactionContext tx) => this;
        public OutboxMessageBuilder<T> WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public OutboxMessageBuilder<T> WithHeader(string k, string v) => this;
        IOutboxMessageBuilder IOutboxMessageBuilder.WithTransaction(IOutboxTransactionContext tx) => this;
        IOutboxMessageBuilder IOutboxMessageBuilder.WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        IOutboxMessageBuilder IOutboxMessageBuilder.WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
    public class OutboxMessageBuilder {
        public OutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx) => this;
        public OutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public OutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
    public interface IOutbox {
        ValueTask StoreAsync<T>(T msg, IOutboxTransactionContext tx, CancellationToken ct = default);
    }
    public static class OutboxPublishExtensions {
        public static OutboxMessageBuilder<T> Publish<T>(this IOutbox outbox, T msg) => new OutboxMessageBuilder<T>();
        public static ValueTask EnqueueAsync<T>(this IOutbox outbox, T msg, IOutboxTransactionContext tx) => default;
    }
    public struct DispatchResult {
        public int Dummy;
        public static DispatchResult Ok() => new DispatchResult { Dummy = 1 };
    }
    public interface IBrokerPublisher {
        ValueTask<DispatchResult> PublishRawAsync(string topic, byte[] payload);
    }
    public class OutboxDispatcherOptions {
        public int MaxRetryCount { get; set; }
        public TimeSpan ReclaimTimeout { get; set; }
    }
    public class PostgreSqlStorageOptions {
        public int MaxDeliveryRetries { get; set; }
        public TimeSpan LeaseDuration { get; set; }
    }
    public class OutboxOptions {
        public void UseSerializer(object s) {}
        public void UseGeneratedTypes() {}
        public void UseGeneratedTypesAndSerialization() {}
        public void UseProtobufSerializer() {}
        public void UseMessagePackSerializer() {}
        public void UseJsonSerializer() {}
        public void UseCustomSerializer() {}
        public void UseSomething() {}
        public void SomethingSerializer() {}
    }
}
";

    private static async Task<ImmutableArray<Diagnostic>> AnalyzeAsync(string source, params MetadataReference[] extraRefs)
    {
        _ = typeof(EricksonLopez.Inbox.InboxConsumerAttribute).Assembly;
        using var workspace = new AdhocWorkspace();
        var references = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
            .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location))
            .Concat(extraRefs)
            .ToList();

        var project = workspace.AddProject("TestProj", LanguageNames.CSharp)
            .WithCompilationOptions(new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary))
            .AddMetadataReferences(references);

        var doc = project.AddDocument("Test.cs", source);
        var compilation = await doc.Project.GetCompilationAsync();
        var analyzers = ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer(), new TransactionRequiredAnalyzer());
        var withAnalyzers = compilation!.WithAnalyzers(analyzers);
        return await withAnalyzers.GetAnalyzerDiagnosticsAsync();
    }

    private static async Task<string> ApplyCodeFixAsync(Document document, Diagnostic diagnostic, CodeFixProvider provider)
    {
        var actions = new List<CodeAction>();
        var context = new CodeFixContext(document, diagnostic, (a, _) => actions.Add(a), CancellationToken.None);
        await provider.RegisterCodeFixesAsync(context);
        if (actions.Count == 0)
        {
            return (await document.GetTextAsync()).ToString();
        }

        var ops = await actions[0].GetOperationsAsync(CancellationToken.None);
        var apply = ops.OfType<ApplyChangesOperation>().FirstOrDefault();
        if (apply is null)
        {
            return (await document.GetTextAsync()).ToString();
        }

        var newDoc = apply.ChangedSolution.GetDocument(document.Id);
        return (await newDoc!.GetTextAsync()).ToString();
    }

    [Fact]
    public void StaleLeaseTimeoutRule_Properties_AreNonEmptyAndMatchContract()
    {
        OutboxMessageAnalyzer.StaleLeaseTimeoutRule.Id.Should().Be("OUTBOX011");
        OutboxMessageAnalyzer.StaleLeaseTimeoutRule.Title.ToString().Should().NotBeNullOrWhiteSpace();
        OutboxMessageAnalyzer.StaleLeaseTimeoutRule.MessageFormat.ToString().Should().Contain("30");
        OutboxMessageAnalyzer.StaleLeaseTimeoutRule.Description.ToString().Should().NotBeNullOrWhiteSpace();
        OutboxMessageAnalyzer.StaleLeaseTimeoutRule.DefaultSeverity.Should().Be(DiagnosticSeverity.Warning);
    }

    [Fact]
    public async Task AllCodeFixProviders_WithNonSourceLocation_DoNotRegisterFixes()
    {
        using var workspace = new AdhocWorkspace();
        var project = workspace.AddProject("TestProj", LanguageNames.CSharp);
        var doc = project.AddDocument("Test.cs", "class C {}");
        var nonSourceLoc = Location.Create("external.dll", new TextSpan(0, 0), new LinePositionSpan());

        var providers = new (CodeFixProvider Provider, DiagnosticDescriptor Rule)[]
        {
            (new OutboxMissingIdCodeFixProvider(), OutboxMessageAnalyzer.MissingIdRule),
            (new OutboxMissingAliasCodeFixProvider(), OutboxMessageAnalyzer.MissingAliasRule),
            (new OutboxMissingInboxConsumerCodeFixProvider(), OutboxMessageAnalyzer.NonIdempotentConsumerRule),
            (new OutboxInfiniteRetriesCodeFixProvider(), OutboxMessageAnalyzer.InfiniteRetriesRule),
            (new OutboxIntegrationEventAliasCodeFixProvider(), OutboxMessageAnalyzer.MissingOutboxMessageAttributeRule),
            (new OutboxMissingSerializerCodeFixProvider(), OutboxMessageAnalyzer.SerializationConfigRule),
            (new OutboxNullTransactionCodeFixProvider(), OutboxMessageAnalyzer.NullTransactionRule)
        };

        foreach (var (provider, rule) in providers)
        {
            var diag = Diagnostic.Create(rule, nonSourceLoc);
            int count = 0;
            await provider.RegisterCodeFixesAsync(new CodeFixContext(doc, diag, (_, _) => count++, CancellationToken.None));
            count.Should().Be(0, $"{provider.GetType().Name} must ignore non-source diagnostics");
        }
    }

    [Fact]
    public async Task InfiniteRetriesCodeFixProvider_AssignmentDiagnostic_ReplacesRightSideWithThree()
    {
        var source = CommonStubs + @"
namespace Test {
    using EricksonLopez.Outbox;
    public class Usage {
        public void Config() {
            var d = new OutboxDispatcherOptions();
            d.MaxRetryCount = 0;
        }
    }
}";
        using var workspace = new AdhocWorkspace();
        var refs = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
            .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location));
        var proj = workspace.AddProject("P", LanguageNames.CSharp).AddMetadataReferences(refs);
        var doc = proj.AddDocument("Test.cs", source);
        var comp = await doc.Project.GetCompilationAsync();
        var diags = await comp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer())).GetAnalyzerDiagnosticsAsync();
        var diag = diags.First(d => d.Id == "OUTBOX009" || d.Id == "OUTBOX004");

        // Trigger InfiniteRetriesCodeFixProvider on assignment node directly
        var assignDiag = Diagnostic.Create(OutboxMessageAnalyzer.InfiniteRetriesRule, diag.Location, 0);
        var fixedCode = await ApplyCodeFixAsync(doc, assignDiag, new OutboxInfiniteRetriesCodeFixProvider());
        fixedCode.Should().Contain("d.MaxRetryCount = 3;");
    }

    [Fact]
    public async Task MissingIdCodeFixProvider_SingleLineBraceClass_InsertsNewlineAndIdProperty()
    {
        var source = @"
namespace EricksonLopez.Outbox { public interface IOutbox<T> { void StoreAsync<TMsg>(); } }
namespace Test {
    public class SingleLineMsg { }
    public class Usage { public void DoWork(EricksonLopez.Outbox.IOutbox<object> o) => o.StoreAsync<SingleLineMsg>(); }
}";
        using var workspace = new AdhocWorkspace();
        var proj = workspace.AddProject("P", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));
        var doc = proj.AddDocument("Test.cs", source);
        var comp = await doc.Project.GetCompilationAsync();
        var diags = await comp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer())).GetAnalyzerDiagnosticsAsync();
        var diag = diags.First(d => d.Id == "OUTBOX001");

        var fixedCode = await ApplyCodeFixAsync(doc, diag, new OutboxMissingIdCodeFixProvider());
        fixedCode.Should().Contain("public class SingleLineMsg {\r\n    public Guid Id { get; } = Guid.NewGuid();");
    }

    [Fact]
    public async Task NullTransactionCodeFixProvider_LocalAndParameterTransactionInScope_PrefersInScopeIdentifier()
    {
        var source = CommonStubs + @"
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;
    [OutboxMessage(""m"")]
    public class M { public Guid Id { get; set; } }
    public class Usage {
        public async Task WithLocal(IOutbox outbox) {
            IOutboxTransactionContext localTx = null!;
            await outbox.StoreAsync(new M(), null);
        }
        public async Task WithParam(IOutbox outbox, IOutboxTransactionContext paramTx) {
            await outbox.StoreAsync(new M(), null);
        }
    }
}";
        using var workspace = new AdhocWorkspace();
        var refs = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
            .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location));
        var proj = workspace.AddProject("P", LanguageNames.CSharp).AddMetadataReferences(refs);
        var doc = proj.AddDocument("Test.cs", source);
        var comp = await doc.Project.GetCompilationAsync();
        var diags = (await comp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer())).GetAnalyzerDiagnosticsAsync())
            .Where(d => d.Id == "OUTBOX007")
            .OrderBy(d => d.Location.SourceSpan.Start)
            .ToArray();
        diags.Should().HaveCount(2);

        var fixedLocal = await ApplyCodeFixAsync(doc, diags[0], new OutboxNullTransactionCodeFixProvider());
        fixedLocal.Should().Contain("await outbox.StoreAsync(new M(), localTx);");

        var fixedParam = await ApplyCodeFixAsync(doc, diags[1], new OutboxNullTransactionCodeFixProvider());
        fixedParam.Should().Contain("await outbox.StoreAsync(new M(), paramTx);");
    }

    [Fact]
    public async Task MissingAliasCodeFixProvider_CallSiteDiagnostics_ResolvesSourceOrReturnsEmptyOnMetadata()
    {
        var metadataSource = "namespace ExternalMsgs { public class ExternalEvent {} }";
        var metaTree = CSharpSyntaxTree.ParseText(metadataSource);
        var metaComp = CSharpCompilation.Create(
            "ExternalMsgsAsm",
            new[] { metaTree },
            new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) },
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var ms = new System.IO.MemoryStream();
        metaComp.Emit(ms).Success.Should().BeTrue();
        var metaRef = MetadataReference.CreateFromImage(ms.ToArray());

        using var workspace = new AdhocWorkspace();
        var proj = workspace.AddProject("P", LanguageNames.CSharp)
            .WithCompilationOptions(new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location))
            .AddMetadataReference(metaRef);

        var doc1 = proj.AddDocument("Messages.cs", "namespace Test { public class CrossFileMsg { public System.Guid Id { get; set; } } }");
        var doc2 = doc1.Project.AddDocument("Caller.cs", @"
namespace EricksonLopez.Outbox { public interface IOutbox<T> { void StoreAsync<TMsg>(); void StoreNonGeneric(); } }
namespace Test {
    public class Usage {
        public void Run(EricksonLopez.Outbox.IOutbox<object> o) {
            o.StoreAsync<ExternalMsgs.ExternalEvent>();
            o.StoreAsync<CrossFileMsg>();
            o.StoreNonGeneric();
        }
    }
}");
        var comp = await doc2.Project.GetCompilationAsync();
        var diags = await comp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer())).GetAnalyzerDiagnosticsAsync();

        // ExternalEvent has no source syntax reference -> CodeFix returns 0 actions
        var callerTree = await doc2.GetSyntaxTreeAsync();
        var extDiag = diags.First(d => d.Id == "OUTBOX002" && d.Location.SourceTree == callerTree);
        var provider = new OutboxMissingAliasCodeFixProvider();
        int extActions = 0;
        await provider.RegisterCodeFixesAsync(new CodeFixContext(doc2, extDiag, (_, _) => extActions++, CancellationToken.None));
        extActions.Should().Be(0);

        // Diagnostic placed manually at StoreAsync<CrossFileMsg>() in Caller.cs resolves CrossFileMsg in Messages.cs
        var callerRoot = await doc2.GetSyntaxRootAsync();
        var crossInv = callerRoot!.DescendantNodes().OfType<Microsoft.CodeAnalysis.CSharp.Syntax.InvocationExpressionSyntax>()
            .First(i => i.ToString().Contains("CrossFileMsg"));
        var crossDiag = Diagnostic.Create(OutboxMessageAnalyzer.MissingAliasRule, crossInv.GetLocation(), "CrossFileMsg");
        var actions = new List<CodeAction>();
        await provider.RegisterCodeFixesAsync(new CodeFixContext(doc2, crossDiag, (a, _) => actions.Add(a), CancellationToken.None));
        actions.Should().ContainSingle();
        var ops = await actions[0].GetOperationsAsync(CancellationToken.None);
        var apply = ops.OfType<ApplyChangesOperation>().Single();
        var updatedMsgText = (await apply.ChangedSolution.GetDocument(doc1.Id)!.GetTextAsync()).ToString();
        updatedMsgText.Should().Contain("[EricksonLopez.Outbox.Contracts.OutboxMessage(\"cross.file.msg\")]");

        // Non-generic invocation returns 0 actions
        var nonGenInv = callerRoot.DescendantNodes().OfType<Microsoft.CodeAnalysis.CSharp.Syntax.InvocationExpressionSyntax>()
            .First(i => i.ToString().Contains("StoreNonGeneric"));
        var nonGenDiag = Diagnostic.Create(OutboxMessageAnalyzer.MissingAliasRule, nonGenInv.GetLocation(), "X");
        int nonGenActions = 0;
        await provider.RegisterCodeFixesAsync(new CodeFixContext(doc2, nonGenDiag, (_, _) => nonGenActions++, CancellationToken.None));
        nonGenActions.Should().Be(0);
    }

    [Fact]
    public async Task MissingSerializerCodeFixProvider_NoArgsInvocation_DoesNotModifyDocument()
    {
        using var workspace = new AdhocWorkspace();
        var proj = workspace.AddProject("P", LanguageNames.CSharp);
        var doc = proj.AddDocument("Test.cs", "class C { void M() { AddOutbox(); } void AddOutbox() {} }");
        var root = await doc.GetSyntaxRootAsync();
        var inv = root!.DescendantNodes().OfType<Microsoft.CodeAnalysis.CSharp.Syntax.InvocationExpressionSyntax>().First();
        var diag = Diagnostic.Create(OutboxMessageAnalyzer.SerializationConfigRule, inv.GetLocation());
        var fixedCode = await ApplyCodeFixAsync(doc, diag, new OutboxMissingSerializerCodeFixProvider());
        fixedCode.Should().Contain("AddOutbox();");
    }

    [Fact]
    public async Task OutboxMessageAnalyzer_Outbox001_002_003_004_005_006_007_EdgeCases()
    {
        var source = CommonStubs + @"
namespace EricksonLopez.Inbox {
    public class InboxConsumerAttribute : Attribute {}
    public class IdempotentConsumerAttribute : Attribute {}
    public interface IInboxConsumerFilter {}
    public interface IInboxIdempotencyChecker {}
    public interface IIdempotencyChecker {}
    public interface IInboxStore {}
    public interface IIdempotencyRepository {}
}
namespace EricksonLopez.Events { public interface IIntegrationEvent {} }
namespace OtherNs {
    public interface IOutbox { void StoreAsync<T>(T msg, object tx); }
    public class CustomRetryPolicy { public CustomRetryPolicy(int maxAttempts) {} }
    public interface IRetryPolicy {}
    public class BackoffPolicy { public BackoffPolicy(int maxAttempts) {} }
    public class ImplRetry : IRetryPolicy { public ImplRetry(int maxAttempts) {} }
}
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;
    using EricksonLopez.Inbox;
    using EricksonLopez.Events;

    public interface IConsumer<T> {}
    public interface IWithGuidId { Guid Id { get; } }
    public interface IWithStringId { string Id { get; } }
    public interface IWithWrongGuidProp { Guid Key { get; } }

    [OutboxMessage(""msg.iface.ok"")]
    public class MsgWithInterfaceGuidId : IWithGuidId { public Guid Id => Guid.Empty; }
    [OutboxMessage(""msg.iface.str"")]
    public class MsgWithInterfaceStringId : IWithStringId { public string Id => """"; }
    [OutboxMessage(""msg.iface.wrong"")]
    public class MsgWithInterfaceWrongProp : IWithWrongGuidProp { public Guid Key => Guid.Empty; }

    public class CustomOutboxImpl : IOutbox {
        public ValueTask StoreAsync<T>(T msg, IOutboxTransactionContext tx, CancellationToken ct = default) => default;
    }

    [Obsolete]
    public class UnrelatedAttrConsumer : IConsumer<object> {}
    [InboxConsumerAttribute]
    public class InboxAttrConsumer : IConsumer<object> {}
    [IdempotentConsumerAttribute]
    public class IdempotentAttrConsumer : IConsumer<object> {}
    public class FieldFilterConsumer : IConsumer<object> { private readonly IInboxConsumerFilter _f = null!; }
    public class PropCheckerConsumer : IConsumer<object> { public IInboxIdempotencyChecker C { get; set; } = null!; }
    public class CtorIdemConsumer : IConsumer<object> { public CtorIdemConsumer(IIdempotencyChecker c) {} }
    public class CtorStoreConsumer : IConsumer<object> { public CtorStoreConsumer(IInboxStore s) {} }
    public class CtorRepoConsumer : IConsumer<object> { public CtorRepoConsumer(IIdempotencyRepository r) {} }

    public class ValidIntegrationEvent : IIntegrationEvent {
        [OutboxMessage(""ok"")]
        public class Ignored {}
    }

    public class Usage {
        public void AddOutbox(Action<OutboxOptions> cfg) {}
        public async Task Run(CustomOutboxImpl customOutbox, OtherNs.IOutbox foreignOutbox, IOutboxTransactionContext tx) {
            await customOutbox.StoreAsync(new MsgWithInterfaceGuidId(), tx);
            await customOutbox.StoreAsync(new MsgWithInterfaceStringId(), tx);
            await customOutbox.StoreAsync(new MsgWithInterfaceWrongProp(), tx);
            await customOutbox.EnqueueAsync(new MsgWithInterfaceGuidId(), default);
            foreignOutbox.StoreAsync(new MsgWithInterfaceGuidId(), null!);

            _ = new OtherNs.BackoffPolicy(101);
            _ = new OtherNs.ImplRetry(0);
            _ = new OtherNs.ImplRetry(1);
            _ = new OtherNs.ImplRetry(100);

            AddOutbox(o => o.UseSerializer(new object()));
            AddOutbox(o => o.UseGeneratedTypesAndSerialization());
            AddOutbox(o => o.UseMessagePackSerializer());
            AddOutbox(o => o.UseJsonSerializer());
            AddOutbox(o => o.UseCustomSerializer());
            AddOutbox(o => o.UseSomething());
            AddOutbox(o => o.SomethingSerializer());
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Count(d => d.Id == "OUTBOX001").Should().Be(2); // MsgWithInterfaceStringId + MsgWithInterfaceWrongProp
        diags.Count(d => d.Id == "OUTBOX003").Should().Be(1); // UnrelatedAttrConsumer only
        diags.Count(d => d.Id == "OUTBOX004").Should().Be(2); // BackoffPolicy(101) + ImplRetry(0)
        diags.Count(d => d.Id == "OUTBOX005").Should().Be(2); // UseSomething + SomethingSerializer
        diags.Count(d => d.Id == "OUTBOX007").Should().Be(1); // customOutbox.EnqueueAsync(..., default)
    }

    [Fact]
    public async Task OutboxMessageAnalyzer_Outbox008_AbandonedBuilderEdgeCases()
    {
        var source = CommonStubs + @"
namespace OtherNs {
    public class OutboxMessageBuilder {}
}
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;

    public class MyCustomBuilder : IOutboxMessageBuilder {
        public IOutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx) => this;
        public IOutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public IOutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }

    [OutboxMessage(""m"")]
    public class Msg { public Guid Id { get; set; } }

    public class Usage {
        public OtherNs.OutboxMessageBuilder GetForeign() => new OtherNs.OutboxMessageBuilder();
        public OutboxMessageBuilder<Msg> ReturnArrow(IOutbox o) => o.Publish(new Msg());
        public OutboxMessageBuilder<Msg> ReturnStmt(IOutbox o) {
            var b = o.Publish(new Msg());
            return b;
        }
        public void Consume(OutboxMessageBuilder<Msg> b) {}

        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx, OutboxMessageBuilder paramBuilder) {
            GetForeign();

            // Custom IOutboxMessageBuilder abandoned -> OUTBOX008
            IOutboxMessageBuilder custom = new MyCustomBuilder();

            // Self-reassigned builder is STILL abandoned -> OUTBOX008 on declarator and assignment
            var selfB = outbox.Publish(new Msg());
            selfB = selfB.WithHeader(""a"", ""b"");

            // Assigned to another variable -> orig is consumed!
            var orig = outbox.Publish(new Msg());
            OutboxMessageBuilder<Msg> copy;
            copy = orig;
            await copy.WithTransaction(tx).StoreAsync();

            // Passed as argument -> argB is consumed!
            var argB = outbox.Publish(new Msg());
            Consume(argB);

            // Parameter builder mutated without StoreAsync -> OUTBOX008
            paramBuilder.WithHeader(""k"", ""v"");
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        var outbox008 = diags.Where(d => d.Id == "OUTBOX008").ToList();
        outbox008.Should().NotContain(d => d.Location.GetLineSpan().StartLinePosition.Line == 0);
        outbox008.Select(d => d.Location.SourceTree!.GetText().ToString(d.Location.SourceSpan)).Should()
            .Contain(s => s.Contains("custom"))
            .And.Contain(s => s.Contains("selfB"))
            .And.Contain(s => s.Contains("paramBuilder.WithHeader"))
            .And.NotContain(s => s.Contains("orig = outbox"))
            .And.NotContain(s => s.Contains("argB"))
            .And.NotContain(s => s.Contains("GetForeign"));
    }

    [Fact]
    public async Task OutboxMessageAnalyzer_Outbox009_004_011_RetryAndLeaseTimeSpanVariants()
    {
        var source = CommonStubs + @"
namespace Test {
    using EricksonLopez.Outbox;
    public class Usage {
        public void Run() {
            var pg = new PostgreSqlStorageOptions();
            pg.MaxDeliveryRetries = 0;   // OUTBOX009
            pg.MaxDeliveryRetries = -1;  // OUTBOX004
            pg.MaxDeliveryRetries = 101; // OUTBOX004
            pg.MaxDeliveryRetries = 1;   // valid
            pg.MaxDeliveryRetries = 100; // valid

            pg.LeaseDuration = TimeSpan.FromSeconds(29);
            pg.LeaseDuration = TimeSpan.FromSeconds(30);
            pg.LeaseDuration = TimeSpan.FromTicks(TimeSpan.TicksPerSecond * 10);
            pg.LeaseDuration = TimeSpan.FromTicks(TimeSpan.TicksPerSecond * 30);
            pg.LeaseDuration = TimeSpan.FromMicroseconds(10_000_000);
            pg.LeaseDuration = TimeSpan.FromMicroseconds(30_000_000);
            pg.LeaseDuration = TimeSpan.Zero;
            pg.LeaseDuration = new TimeSpan();
            pg.LeaseDuration = new TimeSpan(TimeSpan.TicksPerSecond * 5);
            pg.LeaseDuration = new TimeSpan(TimeSpan.TicksPerSecond * 30);
            pg.LeaseDuration = new TimeSpan(0, 0, 29);
            pg.LeaseDuration = new TimeSpan(0, 0, 30);
            pg.LeaseDuration = new TimeSpan(0, 0, 0, 29);
            pg.LeaseDuration = new TimeSpan(0, 0, 0, 30);
            pg.LeaseDuration = new TimeSpan(0, 0, 0, 29, 999);
            pg.LeaseDuration = new TimeSpan(0, 0, 0, 30, 0);
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Count(d => d.Id == "OUTBOX009").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX004").Should().Be(2);
        diags.Count(d => d.Id == "OUTBOX011").Should().Be(9);
    }

    [Fact]
    public async Task OutboxMessageAnalyzer_Outbox012_013_AndTransactionRequiredEdgeCases()
    {
        var source = CommonStubs + @"
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;

    public static class OuterContainer {
        [OutboxMessage(""nested.unreg"")]
        public class NestedMsg { public Guid Id { get; set; } }
    }

    public partial class EmptyJsonContext : System.Text.Json.Serialization.JsonSerializerContext {}

    public class BadCondTrue : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string topic, byte[] payload) =>
            new ValueTask<DispatchResult>(topic == ""a"" ? default : DispatchResult.Ok());
    }
    public class BadCondFalse : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string topic, byte[] payload) =>
            new ValueTask<DispatchResult>(topic == ""a"" ? DispatchResult.Ok() : default);
    }
    public class GoodInitializerPub : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string topic, byte[] payload) =>
            new ValueTask<DispatchResult>(new DispatchResult() { Dummy = 2 });
    }
    public class BadCastAwaitPub : IBrokerPublisher {
        public async ValueTask<DispatchResult> PublishRawAsync(string topic, byte[] payload) {
            return (DispatchResult)(await Task.FromResult<DispatchResult>(default!));
        }
    }

    public class Usage {
        private OutboxMessageBuilder _fieldBuilder = null!;
        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx, IOutboxTransactionContextAccessor acc) {
            await (outbox.Publish(new OuterContainer.NestedMsg()).WithTransaction(tx)).StoreAsync();

            var reassigned = outbox.Publish(new OuterContainer.NestedMsg());
            reassigned = outbox.Publish(new OuterContainer.NestedMsg()).WithTransaction(tx);
            await reassigned.StoreAsync();

            var ambientMutated = outbox.Publish(new OuterContainer.NestedMsg());
            ambientMutated.WithAmbientTransaction(acc);
            await ambientMutated.StoreAsync();

            var afterStore = outbox.Publish(new OuterContainer.NestedMsg());
            await afterStore.StoreAsync(); // OUTBOX010 because WithTransaction is AFTER StoreAsync!
            afterStore.WithTransaction(tx);

            await _fieldBuilder.StoreAsync(); // OUTBOX010 on field receiver
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Count(d => d.Id == "OUTBOX012").Should().Be(3); // BadCondTrue, BadCondFalse, BadCastAwaitPub
        diags.Count(d => d.Id == "OUTBOX013").Should().Be(1); // OuterContainer.NestedMsg
        diags.Count(d => d.Id == "OUTBOX010").Should().Be(2); // afterStore, _fieldBuilder
    }

    [Fact]
    public async Task OutboxMessageAnalyzer_UseMessagePackSerializer_SuppressesOutbox013()
    {
        var source = CommonStubs + @"
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;

    [OutboxMessage(""msg"")]
    public class Msg { public Guid Id { get; set; } }
    public partial class Ctx : System.Text.Json.Serialization.JsonSerializerContext {}
    public class Setup {
        public void AddOutbox(Action<OutboxOptions> cfg) {}
        public void Run() => AddOutbox(o => o.UseMessagePackSerializer());
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Where(d => d.Id == "OUTBOX013").Should().BeEmpty();
    }

    [Fact]
    public async Task OutboxAnalyzers_TimeSpanConstructorsRetryBoundsInterfacesReturnLambdaAndCodeFixGuards_KillRemainingMutants()
    {
        var source = CommonStubs + @"
namespace EricksonLopez.Inbox {
    [AttributeUsage(AttributeTargets.Class)] public sealed class IdempotentConsumerAttribute : Attribute {}
    [AttributeUsage(AttributeTargets.Class)] public sealed class InboxConsumer : Attribute {}
    [AttributeUsage(AttributeTargets.Class)] public sealed class IdempotentConsumer : Attribute {}
}
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Outbox.Contracts;

    public interface RetryPolicy {}
    public class CustomRetry : RetryPolicy {
        public CustomRetry(int maxAttempts) {}
    }

    public interface IMessageHandler {}
    [EricksonLopez.Inbox.IdempotentConsumerAttribute]
    public class SafeConsumer1 : IMessageHandler { public void Handle(object msg) {} }
    [EricksonLopez.Inbox.InboxConsumer]
    public class SafeConsumer2 : IMessageHandler { public void Handle(object msg) {} }
    [EricksonLopez.Inbox.IdempotentConsumer]
    public class SafeConsumer3 : IMessageHandler { public void Handle(object msg) {} }
    public class MissingFilterConsumer : IMessageHandler { public void Handle(object msg) {} }

    public class OutboxRuntimeOptions { public int MaxRetryCount { get; set; } }

    public class ConfigTests {
        public void Configure(
            OutboxDispatcherOptions d,
            OutboxRuntimeOptions r,
            PostgreSqlStorageOptions pg)
        {
            _ = new CustomRetry(0);   // OUTBOX004 via interface IndexOf == 0
            _ = new CustomRetry(100); // exact upper bound 100 -> OK!
            _ = new CustomRetry(101); // OUTBOX004

            d.MaxRetryCount = -1;     // OUTBOX004
            r.MaxRetryCount = 0;      // OUTBOX007
            r.MaxRetryCount = 100;    // exact 100 -> OK
            pg.MaxDeliveryRetries = 0;   // OUTBOX007
            pg.MaxDeliveryRetries = 101; // OUTBOX004

            // TimeSpan 1, 3, 4, 5 arg constructors exercising every arithmetic operator
            d.ReclaimTimeout = new TimeSpan(100_000_000);         // 10s -> OUTBOX009
            d.ReclaimTimeout = new TimeSpan(0, 1, 20);            // 80s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(1, 0, 20);            // 3620s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 0, 1, 0);          // 60s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 1, 0, 0);          // 3600s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(1, 0, 0, 0);          // 86400s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 0, 0, 30, 500);    // 30.5s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 0, 1, 0, 0);       // 60s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 1, 0, 0, 0);       // 3600s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(1, 0, 0, 0, 0);       // 86400s >= 30s -> OK
            d.ReclaimTimeout = new TimeSpan(0, 0, 0, 29, 0);      // 29s < 30s -> OUTBOX009
            pg.LeaseDuration = TimeSpan.FromSeconds(15);          // 15s < 30s -> OUTBOX009
        }

        public OutboxMessageBuilder<string> ReturnSuppressed(IOutbox outbox) {
            var b = outbox.Publish(""a"");
            return b.WithHeader(""k"", ""v"");
        }

        public OutboxMessageBuilder<string> ReturnOtherUnsuppressed(IOutbox outbox, OutboxMessageBuilder<string> other) {
            var b = outbox.Publish(""a"");
            return other; // b is NOT returned -> OUTBOX010!
        }

        private void Consume(object x) {}
        public void ArrowLambdaSuppressedAndUnsuppressed(IOutbox outbox, OutboxMessageBuilder<string> other) {
            var bOk = outbox.Publish(""a"");
            OutboxMessageBuilder<string> okFn() => bOk.WithHeader(""k"", ""v"");
            Consume(okFn());

            var bBad = outbox.Publish(""b"");
            OutboxMessageBuilder<string> badFn() => other; // bBad not consumed -> OUTBOX008!
            Consume(badFn());
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Count(d => d.Id == "OUTBOX004").Should().Be(4); // CustomRetry(0), CustomRetry(101), d=-1, pg=101
        diags.Count(d => d.Id == "OUTBOX009").Should().Be(2); // r=0, pg=0
        diags.Count(d => d.Id == "OUTBOX011").Should().Be(3); // 10s, 29s, LeaseDuration=15s
        diags.Count(d => d.Id == "OUTBOX003").Should().Be(1); // Only MissingFilterConsumer (SafeConsumer1..3 suppressed!)
        diags.Count(d => d.Id == "OUTBOX008").Should().Be(2); // ReturnOtherUnsuppressed, bBad

        // CodeFix providers handle Location.None / non-source locations without throwing or registering fixes
        using var ws = new AdhocWorkspace();
        var doc = ws.AddProject("P", LanguageNames.CSharp).AddDocument("A.cs", "class C {}");
        var rule = new DiagnosticDescriptor("OUTBOX004", "t", "m", "c", DiagnosticSeverity.Warning, true);
        var noLocDiag = Diagnostic.Create(rule, Location.None);

        foreach (CodeFixProvider provider in new CodeFixProvider[]
        {
            new OutboxInfiniteRetriesCodeFixProvider(),
            new OutboxMissingSerializerCodeFixProvider(),
            new OutboxNullTransactionCodeFixProvider(),
            new OutboxMissingAliasCodeFixProvider(),
            new OutboxIntegrationEventAliasCodeFixProvider(),
            new OutboxMissingInboxConsumerCodeFixProvider()
        })
        {
            var actions = new List<CodeAction>();
            await provider.RegisterCodeFixesAsync(new CodeFixContext(doc, noLocDiag, (a, _) => actions.Add(a), CancellationToken.None));
            actions.Should().BeEmpty();
            provider.FixableDiagnosticIds.Should().NotBeEmpty();
            provider.GetFixAllProvider().Should().NotBeNull();
        }
    }

    [Fact]
    public async Task OutboxAnalyzers_SerializerMethodsCollectorExtensionsAndForeignBuilderNamespace_KillRemainingMutants()
    {
        var source = CommonStubs + @"
namespace EricksonLopez.Outbox {
    public interface IOutboxCollector { void Enqueue<T>(T msg); }
    public static class OutboxExtensions {
        public static void EnqueueAsync<T>(this IOutboxCollector c, T msg) {}
    }
    public class CollectorImpl : IOutboxCollector { public void Enqueue<T>(T msg) {} }
    public class MyCustomBuilder : IOutboxMessageBuilder {
        public IOutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx) => this;
        public IOutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public IOutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
}
namespace ForeignNs {
    using System.Threading;
    using System.Threading.Tasks;
    public interface IOutboxMessageBuilder { ValueTask StoreAsync(CancellationToken ct = default); }
    public class ForeignBuilder : IOutboxMessageBuilder { public ValueTask StoreAsync(CancellationToken ct = default) => default; }
    public class OutboxMessageBuilder { public ValueTask StoreAsync(CancellationToken ct = default) => default; }
}
namespace Test {
    using EricksonLopez.Outbox;
    public class PlainUnmarkedMsg {}
    public class Setup {
        public void AddOutbox(Action<OutboxOptions> cfg) {}
        public void ConfigureAll() {
            AddOutbox(o => o.UseGeneratedTypes());
            AddOutbox(o => o.UseGeneratedTypesAndSerialization());
            AddOutbox(o => o.UseProtobufSerializer());
            AddOutbox(o => o.UseJsonSerializer());
            AddOutbox(o => o.UseSerializer(new object()));
        }
        public async Task RunBuilders(CollectorImpl collector, ForeignNs.OutboxMessageBuilder foreign, ForeignNs.ForeignBuilder foreignIface) {
            collector.Enqueue(new PlainUnmarkedMsg());       // triggers OUTBOX001 on PlainUnmarkedMsg!
            await foreign.StoreAsync();                     // ForeignNs OutboxMessageBuilder must NOT trigger OUTBOX010!
            await foreignIface.StoreAsync();
            var foreignAbandoned = new ForeignNs.ForeignBuilder();
            _ = foreignAbandoned;                           // ForeignNs IOutboxMessageBuilder must NOT trigger OUTBOX008!
            var abandoned = new MyCustomBuilder();          // MyCustomBuilder abandoned MUST trigger OUTBOX008!
            var sub = new OutboxMessageBuilder();
            await sub.StoreAsync();                         // OutboxMessageBuilder without WithTransaction MUST trigger OUTBOX010!
        }
    }
}";
        var diags = await AnalyzeAsync(source);
        diags.Where(d => d.Id == "OUTBOX005").Should().BeEmpty();
        diags.Count(d => d.Id == "OUTBOX001").Should().BeGreaterThanOrEqualTo(1);
        diags.Count(d => d.Id == "OUTBOX008").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX010").Should().Be(1);
    }

    [Fact]
    public async Task OutboxAnalyzers_DeepEdgeCasesAndCodeFixSemantics_KillRemainingMutants()
    {
        var source = CommonStubs + @"
namespace EricksonLopez.Inbox {
    public class InboxConsumerAttribute : Attribute {}
    public class IdempotentConsumerAttribute : Attribute {}
}
namespace EricksonLopez.Outbox {
    public class ForeignStorageOptions { public TimeSpan LeaseDuration { get; set; } }
    public struct RichDispatchResult { }
}
namespace Test {
    using EricksonLopez.Outbox;
    using EricksonLopez.Inbox;
    public interface IInboxMessageHandler<T> {}

    [InboxConsumer]
    public class ShortAttrConsumer : IInboxMessageHandler<string> {}

    [IdempotentConsumerAttribute]
    public class LongAttrConsumer : IInboxMessageHandler<string> {}

    public class DefaultWrappedPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) => new ValueTask<DispatchResult>(default(DispatchResult));
    }

    public class ExplicitWrappedOkPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) => new ValueTask<DispatchResult>(DispatchResult.Ok());
    }

    public class InitSyntaxPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) => ValueTask.FromResult(new DispatchResult { Dummy = 1 });
    }

    public class EdgeCases {
        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx) {
            var foreign = new ForeignStorageOptions { LeaseDuration = TimeSpan.FromSeconds(5) }; // NOT PostgreSqlStorageOptions -> NO OUTBOX011!
            var opt = new OutboxDispatcherOptions { MaxRetryCount = -1 }; // OUTBOX004

            await outbox.StoreAsync(new PlainMsg(), default); // OUTBOX007 on default literal!

            outbox.Publish(""chained-stmt"").WithHeader(""k1"", ""v1"").WithHeader(""k2"", ""v2""); // OUTBOX008 on multi-chained stmt!

            OutboxMessageBuilder<string> noInit;
            noInit = outbox.Publish(""no-init"");
            await noInit.WithTransaction(tx).StoreAsync();

            var uninit = default(OutboxMessageBuilder<string>);
            _ = uninit;
        }

        public OutboxMessageBuilder<string> ReturnLocal(IOutbox outbox) {
            var b = outbox.Publish(""ret-local"");
            return b.WithHeader(""a"", ""b"");
        }

        public void MissingAliasAndNullTx(IOutbox outbox) {
            outbox.EnqueueAsync(new PlainMsg(), null); // OUTBOX007 on null literal!
        }
    }
    public class PlainMsg {}
}";
        var diags = await AnalyzeAsync(source);
        diags.Where(d => d.Id == "OUTBOX003").Should().BeEmpty();
        diags.Where(d => d.Id == "OUTBOX011").Should().BeEmpty();
        diags.Count(d => d.Id == "OUTBOX004").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX007").Should().Be(2);
        diags.Count(d => d.Id == "OUTBOX008").Should().Be(3);
        diags.Count(d => d.Id == "OUTBOX012").Should().Be(1);

        // Exercise CodeFixProviders on real in-source diagnostics
        using var ws = new AdhocWorkspace();
        var proj = ws.AddProject("P", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(ValueTask).Assembly.Location))
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(Enumerable).Assembly.Location));
        var doc = proj.AddDocument("Test.cs", source);
        var semanticModel = await doc.GetSemanticModelAsync();
        var comp = semanticModel!.Compilation;

        foreach (var (diag, provider) in new (Diagnostic? D, CodeFixProvider P)[]
        {
            (diags.FirstOrDefault(d => d.Id == "OUTBOX004"), new OutboxInfiniteRetriesCodeFixProvider()),
            (diags.FirstOrDefault(d => d.Id == "OUTBOX007"), new OutboxNullTransactionCodeFixProvider()),
            (diags.FirstOrDefault(d => d.Id == "OUTBOX001"), new OutboxMissingAliasCodeFixProvider())
        })
        {
            diag.Should().NotBeNull();
            var actions = new List<CodeAction>();
            await provider.RegisterCodeFixesAsync(new CodeFixContext(doc, diag!, (a, _) => actions.Add(a), CancellationToken.None));
            actions.Should().NotBeEmpty();
            var ops = await actions[0].GetOperationsAsync(CancellationToken.None);
            ops.OfType<ApplyChangesOperation>().Should().NotBeEmpty();
        }
        comp.Should().NotBeNull();
    }

    [Fact]
    public async Task OutboxMessageAndTransactionAnalyzers_RemainingGuardsSerializersAndCodeFixes_KillMutantsToOver95()
    {
        // 1. Descriptor contract checks (Category == "Reliability" etc.)
        var msgAnalyzer = new OutboxMessageAnalyzer();
        msgAnalyzer.SupportedDiagnostics.Should().Contain(d => d.Id == "OUTBOX007" && d.Category == "Reliability");
        msgAnalyzer.SupportedDiagnostics.Should().Contain(d => d.Id == "OUTBOX011" && d.Category == "Reliability");
        msgAnalyzer.SupportedDiagnostics.Should().Contain(d => d.Id == "OUTBOX012" && d.Category == "Reliability");

        // 2. Serializer extension methods individually suppress OUTBOX005
        foreach (var methodCall in new[]
        {
            "opts.UseProtobufSerializer();",
            "opts.UseMessagePackSerializer();",
            "opts.UseJsonSerializer();",
            "opts.UseGeneratedTypes();",
            "opts.UseGeneratedTypesAndSerialization();",
            "opts.UseSerializer(new object());"
        })
        {
            var serSrc = CommonStubs + $@"
namespace TestApp {{
    public static class Setup {{
        public static void Configure() {{
            var opts = new EricksonLopez.Outbox.OutboxOptions();
            {methodCall}
            EricksonLopez.Outbox.OutboxServiceCollectionExtensions.AddOutbox(new object());
        }}
    }}
}}
namespace EricksonLopez.Outbox {{
    public static class OutboxServiceCollectionExtensions {{
        public static void AddOutbox(object sc) {{}}
    }}
}}";
            var serDiags = await AnalyzeAsync(serSrc);
            serDiags.Where(d => d.Id == "OUTBOX005").Should().BeEmpty($"method '{methodCall}' must satisfy OUTBOX005");
        }

        // 3. IOutboxCollector, OutboxExtensions, interface Id, IConsumer property/method attributes,
        //    ICustomRetryPolicy interface, IOutboxMessageBuilder return/chain/non-NS, MaxRetryCount=0/1/100/101,
        //    DispatchResult init syntax, TransactionRequiredAnalyzer parens & span boundary
        var source = CommonStubs + @"
namespace EricksonLopez.Outbox {
    public interface IOutboxCollector {
        ValueTask EnqueueAsync<T>(T msg, IOutboxTransactionContext tx);
    }
    public static class OutboxExtensions {
        public static ValueTask EnqueueAsync<T>(this IOutbox outbox, T msg, IOutboxTransactionContext tx) => default;
    }
}
namespace OtherNs {
    public class OutboxMessageBuilder {
        public OutboxMessageBuilder WithHeader(string k, string v) => this;
    }
}
namespace EricksonLopez.Inbox {
    [AttributeUsage(AttributeTargets.All)] public sealed class InboxConsumerAttribute : Attribute {}
    [AttributeUsage(AttributeTargets.All)] public sealed class IdempotentConsumerAttribute : Attribute {}
    [AttributeUsage(AttributeTargets.All)] public sealed class InboxConsumer : Attribute {}
    [AttributeUsage(AttributeTargets.All)] public sealed class IdempotentConsumer : Attribute {}
    public interface IInboxStore {}
    public interface IInboxConsumerFilter {}
}
namespace TestApp {
    using EricksonLopez.Outbox;
    public interface IConsumer<in T> {}
    public interface IHasGuidId { Guid Id { get; } }
    public interface IHasIntId { int Id { get; } }
    public interface ICustomRetryPolicy {}

    [EricksonLopez.Outbox.Contracts.OutboxMessage(""iface-guid"")]
    public class MsgWithInterfaceGuid : IHasGuidId {
        public Guid Id => Guid.NewGuid();
    }

    public class MsgMissingAliasAndWrongId : IHasIntId {
        public int Id => 42;
    }

    public class PropertyInboxConsumer : IConsumer<string> {
        public EricksonLopez.Inbox.IInboxStore Store { get; }
    }
    public class CtorInboxConsumer : IConsumer<string> {
        public CtorInboxConsumer(EricksonLopez.Inbox.IInboxConsumerFilter f) {}
    }
    public class MethodAttr1Consumer : IConsumer<string> {
        [EricksonLopez.Inbox.InboxConsumer] public void Handle() {}
    }
    public class MethodAttr2Consumer : IConsumer<string> {
        [EricksonLopez.Inbox.IdempotentConsumer] public void Handle() {}
    }
    public class UnprotectedConsumer : IConsumer<string> {}

    public class CustomPolicyViaInterface : ICustomRetryPolicy {
        public CustomPolicyViaInterface(int maxAttempts) {}
    }

    public class ValidDispatchInitPublisher : EricksonLopez.Outbox.IBrokerPublisher {
        public ValueTask<EricksonLopez.Outbox.DispatchResult> PublishRawAsync(string topic, byte[] payload) =>
            ValueTask.FromResult(new EricksonLopez.Outbox.DispatchResult { Dummy = 2 });
    }
    public class InvalidValueTaskCtorPublisher : EricksonLopez.Outbox.IBrokerPublisher {
        public ValueTask<EricksonLopez.Outbox.DispatchResult> PublishRawAsync(string topic, byte[] payload) =>
            new ValueTask<EricksonLopez.Outbox.DispatchResult>(new EricksonLopez.Outbox.DispatchResult());
    }

    public sealed class Usage {
        public EricksonLopez.Outbox.IOutboxMessageBuilder HelperBuilder { get; }

        public async Task Execute(
            EricksonLopez.Outbox.IOutbox outbox,
            EricksonLopez.Outbox.IOutboxCollector collector,
            EricksonLopez.Outbox.IOutboxTransactionContext tx)
        {
            await collector.EnqueueAsync(new MsgMissingAliasAndWrongId(), default); // OUTBOX001 + OUTBOX002
            await EricksonLopez.Outbox.OutboxExtensions.EnqueueAsync(outbox, new MsgWithInterfaceGuid(), default); // OUTBOX007 (no OUTBOX001/002)
            await EricksonLopez.Outbox.OutboxExtensions.EnqueueAsync(outbox, new MsgWithInterfaceGuid(), tx: default); // OUTBOX007 (named tx)

            _ = new CustomPolicyViaInterface(0); // OUTBOX004
            var zeroOpt = new EricksonLopez.Outbox.OutboxDispatcherOptions { MaxRetryCount = 0 }; // OUTBOX009
            var minOkOpt = new EricksonLopez.Outbox.OutboxDispatcherOptions { MaxRetryCount = 1, ReclaimTimeout = TimeSpan.FromSeconds(30) }; // ok
            var maxOkOpt = new EricksonLopez.Outbox.OutboxDispatcherOptions { MaxRetryCount = 100 }; // ok
            var overOpt = new EricksonLopez.Outbox.OutboxDispatcherOptions { MaxRetryCount = 101 }; // OUTBOX004
            var leaseBad = new EricksonLopez.Outbox.OutboxDispatcherOptions { ReclaimTimeout = TimeSpan.FromSeconds(10) }; // OUTBOX011
            var coreLeaseBad = new OutboxOptionsExtra { ReclaimTimeout = TimeSpan.FromSeconds(29) }; // ok unless named OutboxOptions/OutboxDispatcherOptions

            // Abandoned IOutboxMessageBuilder via property chain vs OtherNs.OutboxMessageBuilder
            HelperBuilder.WithHeader(""k"", ""v""); // OUTBOX008
            new OtherNs.OutboxMessageBuilder().WithHeader(""a"", ""b""); // NO OUTBOX008

            // TransactionRequiredAnalyzer: parenthesized receiver + initializer + post-StoreAsync assignment boundary
            await ((outbox.Publish(""paren""))).WithTransaction(tx).StoreAsync(); // NO OUTBOX010
            var bInit = outbox.Publish(""init"").WithTransaction(tx);
            await bInit.StoreAsync(); // NO OUTBOX010
            var bAfter = outbox.Publish(""after"");
            await bAfter.StoreAsync(); // OUTBOX010 because assignment below comes AFTER StoreAsync!
            bAfter = bAfter.WithTransaction(tx);
        }

        public EricksonLopez.Outbox.IOutboxMessageBuilder ReturnIBuilder(EricksonLopez.Outbox.IOutboxMessageBuilder b) => b.WithHeader(""r"", ""1"");
    }

    public class OutboxOptionsExtra {
        public TimeSpan ReclaimTimeout { get; set; }
    }
}";

        var diags = await AnalyzeAsync(source);
        diags.Count(d => d.Id == "OUTBOX001").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX002").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX003").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX004").Should().Be(2);
        diags.Count(d => d.Id == "OUTBOX007").Should().Be(2);
        diags.Count(d => d.Id == "OUTBOX008").Should().Be(2);
        diags.Count(d => d.Id == "OUTBOX009").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX010").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX011").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX012").Should().Be(1);

        // 4. CodeFix guards: Location.None + single-line vs multi-line OutboxMissingIdCodeFixProvider
        var descriptorNone = new DiagnosticDescriptor("OUTBOX002", "t", "m", "Usage", DiagnosticSeverity.Error, true);
        var noLocDiag = Diagnostic.Create(descriptorNone, Location.None);

        using var ws = new AdhocWorkspace();
        var proj = ws.AddProject("CF", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));
        var doc = proj.AddDocument("Single.cs", "public class SingleLineNoId { }\r\npublic class MultiLineNoId\r\n{\r\n}");
        var root = await doc.GetSyntaxRootAsync();

        foreach (var (diagId, provider) in new (string Id, CodeFixProvider Provider)[]
        {
            ("OUTBOX002", new OutboxMissingIdCodeFixProvider()),
            ("OUTBOX001", new OutboxMissingAliasCodeFixProvider()),
            ("OUTBOX004", new OutboxInfiniteRetriesCodeFixProvider()),
            ("OUTBOX005", new OutboxMissingSerializerCodeFixProvider()),
            ("OUTBOX007", new OutboxNullTransactionCodeFixProvider())
        })
        {
            var dNone = Diagnostic.Create(new DiagnosticDescriptor(diagId, "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.None);
            var actsNone = new List<CodeAction>();
            await provider.RegisterCodeFixesAsync(new CodeFixContext(doc, dNone, (a, _) => actsNone.Add(a), CancellationToken.None));
            actsNone.Should().BeEmpty();
        }

        // Single-line class brace formatting vs multi-line brace formatting
        var singleIdent = root!.DescendantTokens().First(t => t.Text == "SingleLineNoId");
        var multiIdent = root.DescendantTokens().First(t => t.Text == "MultiLineNoId");
        var idProvider = new OutboxMissingIdCodeFixProvider();
        var fixedSingle = await ApplyCodeFixAsync(doc, Diagnostic.Create(descriptorNone, singleIdent.GetLocation()), idProvider);
        fixedSingle.Should().Contain("SingleLineNoId {\r\n    public Guid Id { get; } = Guid.NewGuid();");
        var fixedMulti = await ApplyCodeFixAsync(doc, Diagnostic.Create(descriptorNone, multiIdent.GetLocation()), idProvider);
        fixedMulti.Should().Contain("public Guid Id { get; } = Guid.NewGuid();");
    }

    [Fact]
    public async Task OutboxAnalyzers_ExternalTypesChainsBoundariesAndNonTreeLocations_KillFinalMutants()
    {
        // Compile an external reference assembly containing a message type without [OutboxMessage] and a foreign OutboxExtensions
        var extTree = CSharpSyntaxTree.ParseText(@"
namespace ExternalAssembly {
    public class ExternalUnregisteredMsg {}
}
namespace FakeOutboxNs {
    public static class OutboxExtensions {
        public static void EnqueueAsync(object a, object tx) {}
    }
}");
        var extComp = CSharpCompilation.Create(
            "ExtTestAsm",
            new[] { extTree },
            new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) },
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var ms = new System.IO.MemoryStream();
        extComp.Emit(ms).Success.Should().BeTrue();
        var extRef = MetadataReference.CreateFromImage(ms.ToArray());

        var source = CommonStubs + @"
namespace EricksonLopez.Outbox {
    public interface IOutboxCollector {
        ValueTask EnqueueAsync<T>(T msg, IOutboxTransactionContext tx);
    }
    public static class OutboxExtensions {
        public static ValueTask StoreAsync<T>(this IOutbox outbox, T msg, IOutboxTransactionContext tx) => default;
    }
}
namespace TestExtra {
    using EricksonLopez.Outbox;
    public interface IHasGuid { Guid Id { get; } }
    public interface IUnrelated { void Ping(); }

    [EricksonLopez.Outbox.Contracts.OutboxMessage(""with-iface-guid"")]
    public class MsgWithGuidViaInterface : IHasGuid {
        public Guid Id => Guid.NewGuid();
    }

    public class NonRetryCtorWithZero : IUnrelated {
        public NonRetryCtorWithZero(int maxAttempts) {}
        public void Ping() {}
    }

    public class Runner {
        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx) {
            await outbox.StoreAsync(new MsgWithGuidViaInterface(), tx); // checks L421 without OUTBOX002!
            await outbox.StoreAsync(new ExternalAssembly.ExternalUnregisteredMsg(), tx); // external type -> OUTBOX001/002 on invocation!
            await EricksonLopez.Outbox.OutboxExtensions.StoreAsync(outbox, new MsgWithGuidViaInterface(), tx); // hits OutboxExtensions check!
            FakeOutboxNs.OutboxExtensions.EnqueueAsync(outbox, null); // non-EricksonLopez OutboxExtensions -> NO OUTBOX007!
            _ = new NonRetryCtorWithZero(0); // NOT RetryPolicy interface -> NO OUTBOX004!

            // Multi-chained statement mutation (hits TryGetRootReceiverSymbol loop)
            var bChain = outbox.Publish(""chain"");
            bChain.WithHeader(""a"", ""b"").WithHeader(""c"", ""d"");
            await bChain.WithTransaction(tx).StoreAsync();

            // Parenthesized wrapping OUTSIDE WithTransaction (hits TransactionRequiredAnalyzer L94)
            await (((outbox.Publish(""outer-paren"")).WithTransaction(tx))).StoreAsync();
        }

        public OutboxMessageBuilder<string> ReturnParen(OutboxMessageBuilder<string> b) {
            return ((b)).WithHeader(""x"", ""y""); // hits UnwrapFluentReceiver paren + inv
        }
    }
}";
        var diags = await AnalyzeAsync(source, extRef);
        diags.Where(d => d.Id == "OUTBOX004").Should().BeEmpty();
        diags.Where(d => d.Id == "OUTBOX007").Should().BeEmpty();
        diags.Where(d => d.Id == "OUTBOX008").Should().BeEmpty();
        diags.Where(d => d.Id == "OUTBOX010").Should().BeEmpty();
        diags.Count(d => d.Id == "OUTBOX001").Should().Be(1);
        diags.Count(d => d.Id == "OUTBOX002").Should().Be(1);

        // Isolated OutboxOptions.ReclaimTimeout test (L1082)
        var coreLeaseSrc = @"
using System;
namespace EricksonLopez.Outbox {
    public class OutboxOptions {
        public TimeSpan ReclaimTimeout { get; set; }
    }
}
namespace UseCore {
    public static class Setup {
        public static void Run() {
            var o = new EricksonLopez.Outbox.OutboxOptions { ReclaimTimeout = TimeSpan.FromSeconds(5) };
        }
    }
}";
        var leaseDiags = await AnalyzeAsync(coreLeaseSrc);
        leaseDiags.Count(d => d.Id == "OUTBOX011").Should().Be(1);

        // Non-in-source location (IsInSource == false, Location != Location.None) on CodeFixProviders
        using var ws = new AdhocWorkspace();
        var proj = ws.AddProject("CF2", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));
        var doc = proj.AddDocument("InProj.cs", "public class X {}");
        var nonSourceLoc = Location.Create("MissingFile.cs", new TextSpan(0, 1), default);
        foreach (var (id, p) in new (string, CodeFixProvider)[]
        {
            ("OUTBOX001", new OutboxMissingAliasCodeFixProvider()),
            ("OUTBOX002", new OutboxMissingIdCodeFixProvider()),
            ("OUTBOX004", new OutboxInfiniteRetriesCodeFixProvider()),
            ("OUTBOX005", new OutboxMissingSerializerCodeFixProvider()),
            ("OUTBOX007", new OutboxNullTransactionCodeFixProvider())
        })
        {
            var d = Diagnostic.Create(new DiagnosticDescriptor(id, "t", "m", "Usage", DiagnosticSeverity.Error, true), nonSourceLoc);
            var acts = new List<CodeAction>();
            await p.RegisterCodeFixesAsync(new CodeFixContext(doc, d, (a, _) => acts.Add(a), CancellationToken.None));
            acts.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task OutboxAnalyzers_CodeFixGuardsMultiDocInterfaceIdsComputedPropsAndLocationSpans_KillToOver95()
    {
        // 1. CodeFixProviders: non-source Location & Location.None against a doc with valid Invocation/Argument at span 0
        using var ws = new AdhocWorkspace();
        var proj = ws.AddProject("CF3", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));
        var docWithSyntaxAt0 = proj.AddDocument("AtZero.cs", "class C { void M() { Foo(null); x = new BackoffPolicy(maxAttempts: 0); } }");
        var spanAtCall = new TextSpan(21, 9);
        var spanAtArg = new TextSpan(25, 4);
        var nonSourceCallLoc = Location.Create("OtherMissing.cs", spanAtCall, default);
        var nonSourceArgLoc = Location.Create("OtherMissing.cs", spanAtArg, default);

        foreach (var (id, loc, p) in new (string, Location, CodeFixProvider)[]
        {
            ("OUTBOX004", nonSourceArgLoc, new OutboxInfiniteRetriesCodeFixProvider()),
            ("OUTBOX004", Location.None, new OutboxInfiniteRetriesCodeFixProvider()),
            ("OUTBOX005", nonSourceCallLoc, new OutboxMissingSerializerCodeFixProvider()),
            ("OUTBOX005", Location.None, new OutboxMissingSerializerCodeFixProvider()),
            ("OUTBOX007", nonSourceArgLoc, new OutboxNullTransactionCodeFixProvider()),
            ("OUTBOX007", Location.None, new OutboxNullTransactionCodeFixProvider()),
            ("OUTBOX006", nonSourceCallLoc, new OutboxIntegrationEventAliasCodeFixProvider()),
            ("OUTBOX003", nonSourceCallLoc, new OutboxMissingInboxConsumerCodeFixProvider())
        })
        {
            var d = Diagnostic.Create(new DiagnosticDescriptor(id, "t", "m", "Usage", DiagnosticSeverity.Error, true), loc);
            var acts = new List<CodeAction>();
            await p.RegisterCodeFixesAsync(new CodeFixContext(docWithSyntaxAt0, d, (a, _) => acts.Add(a), CancellationToken.None));
            acts.Should().BeEmpty();
        }

        // OutboxInfiniteRetriesCodeFixProvider: argument inside AssignmentExpression registers ONLY 1 code action (kills return; at L62)
        var assignDoc = proj.AddDocument("AssignArg.cs", "class Policy { public Policy(int maxAttempts) {} int MaxAttempts { get; set; } void M() { Policy p; p = new Policy(maxAttempts: 0); } }");
        var assignText = (await assignDoc.GetTextAsync()).ToString();
        var argStart = assignText.IndexOf("maxAttempts: 0", StringComparison.Ordinal);
        var argDiag = Diagnostic.Create(
            new DiagnosticDescriptor("OUTBOX004", "t", "m", "Usage", DiagnosticSeverity.Error, true),
            Location.Create(await assignDoc.GetSyntaxTreeAsync() ?? throw new InvalidOperationException(), new TextSpan(argStart, 14)));
        var argActs = new List<CodeAction>();
        await new OutboxInfiniteRetriesCodeFixProvider().RegisterCodeFixesAsync(new CodeFixContext(assignDoc, argDiag, (a, _) => argActs.Add(a), CancellationToken.None));
        argActs.Should().ContainSingle();

        // OutboxMissingAliasCodeFixProvider: 2-document solution where diagnostic is in DocA while contextDocument is DocB
        var multiProj = ws.AddProject("MultiDoc", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location));
        var docA = multiProj.AddDocument("DocA.cs", @"
namespace N {
    public class MsgInA {}
    public static class Caller {
        public static void Call(Outbox o) { o.StoreAsync(new MsgInB()); }
    }
    public class Outbox { public void StoreAsync<T>(T m) {} }
}");
        var docB = docA.Project.AddDocument("DocB.cs", "namespace N { public class MsgInB {} }");
        var treeA = await docA.Project.GetDocument(docA.Id)!.GetSyntaxTreeAsync();
        var textA = (await treeA!.GetTextAsync()).ToString();
        var msgInAIdx = textA.IndexOf("MsgInA", StringComparison.Ordinal);
        var callIdx = textA.IndexOf("StoreAsync(new MsgInB())", StringComparison.Ordinal);
        var aliasProv = new OutboxMissingAliasCodeFixProvider();

        var diagOnA = Diagnostic.Create(new DiagnosticDescriptor("OUTBOX001", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.Create(treeA, new TextSpan(msgInAIdx, 6)));
        var actsA = new List<CodeAction>();
        await aliasProv.RegisterCodeFixesAsync(new CodeFixContext(docB, diagOnA, (a, _) => actsA.Add(a), CancellationToken.None));
        actsA.Should().ContainSingle();
        var opsA = await actsA[0].GetOperationsAsync(CancellationToken.None);
        var solA = opsA.OfType<ApplyChangesOperation>().Single().ChangedSolution;
        (await solA.GetDocument(docA.Id)!.GetTextAsync()).ToString().Should().Contain("OutboxMessage(\"msg.in.a\")");

        var diagCallInA = Diagnostic.Create(new DiagnosticDescriptor("OUTBOX001", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.Create(treeA, new TextSpan(callIdx, 10)));
        var actsB = new List<CodeAction>();
        await aliasProv.RegisterCodeFixesAsync(new CodeFixContext(docB, diagCallInA, (a, _) => actsB.Add(a), CancellationToken.None));
        actsB.Should().ContainSingle();
        var opsB = await actsB[0].GetOperationsAsync(CancellationToken.None);
        var solB = opsB.OfType<ApplyChangesOperation>().Single().ChangedSolution;
        (await solB.GetDocument(docB.Id)!.GetTextAsync()).ToString().Should().Contain("OutboxMessage(\"msg.in.b\")");

        // 2. Analyzer kills: external type line vs in-source line, explicit interface Id, computed property on IConsumer, builder types & initializers
        var extTree = CSharpSyntaxTree.ParseText("namespace Ext2 { public class ExtNoAlias {} }");
        var extComp = CSharpCompilation.Create("Ext2Asm", new[] { extTree }, new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) }, new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var extMs = new System.IO.MemoryStream();
        extComp.Emit(extMs).Success.Should().BeTrue();
        var extRef = MetadataReference.CreateFromImage(extMs.ToArray());

        var analyzerSrc = CommonStubs + @"
namespace EricksonLopez.Inbox {
    public interface IInboxStore {}
}
namespace EricksonLopez.Outbox {
    public interface IOutboxCollector {
        ValueTask EnqueueAsync<T>(T msg, IOutboxTransactionContext tx);
    }
    public static class OutboxExtensions {
        public static ValueTask StoreAsync<T>(this IOutbox outbox, T msg, IOutboxTransactionContext tx) => default;
    }
    public sealed class CustomInNsBuilder : IOutboxMessageBuilder {
        public IOutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx) => this;
        public IOutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public IOutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
}
namespace ForeignBuilderNs {
    using System.Threading;
    using System.Threading.Tasks;
    using EricksonLopez.Outbox;
    public sealed class OutboxMessageBuilder {
        public OutboxMessageBuilder WithHeader(string k, string v) => this;
    }
    public sealed class ForeignBuilderImpl : IOutboxMessageBuilder {
        public IOutboxMessageBuilder WithTransaction(IOutboxTransactionContext tx) => this;
        public IOutboxMessageBuilder WithAmbientTransaction(IOutboxTransactionContextAccessor acc) => this;
        public IOutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
}
namespace TestKill {
    using EricksonLopez.Outbox;
    public interface IExplicitGuid { Guid Id { get; } }
    public interface IExplicitInt { int Id { get; } }
    public interface IConsumer<in T> {}

    [EricksonLopez.Outbox.Contracts.OutboxMessage(""exp-guid"")]
    public class MsgExplicitGuid : IExplicitGuid {
        Guid IExplicitGuid.Id => Guid.NewGuid();
    }
    [EricksonLopez.Outbox.Contracts.OutboxMessage(""exp-int"")]
    public class MsgExplicitInt : IExplicitInt {
        int IExplicitInt.Id => 7;
    }
    public class InSourcePlainMsg {}

    public class ComputedPropConsumer : IConsumer<string> {
        public EricksonLopez.Inbox.IInboxStore Store => null!;
    }

    public sealed class Runner {
        public async Task Run(IOutbox outbox, IOutboxCollector collector, IOutboxTransactionContext tx) {
            await outbox.StoreAsync(new MsgExplicitGuid(), tx); // NO OUTBOX002 via interface!
            await outbox.StoreAsync(new MsgExplicitInt(), tx);  // OUTBOX002!
            await collector.EnqueueAsync(new InSourcePlainMsg(), tx); // OUTBOX001 on InSourcePlainMsg line + OUTBOX002!
            await EricksonLopez.Outbox.OutboxExtensions.StoreAsync(outbox, new Ext2.ExtNoAlias(), tx); // OUTBOX001 + OUTBOX002 on call line!

            var bForeignName = new ForeignBuilderNs.OutboxMessageBuilder();
            var bForeignIface = new ForeignBuilderNs.ForeignBuilderImpl();
            var bInNs = new CustomInNsBuilder(); // OUTBOX008

            var bInitAb = outbox.Publish(""init-ab""); // OUTBOX008 on declarator ONLY
            bInitAb.WithHeader(""k"", ""v"");

            OutboxMessageBuilder<string> bNoInitAb;
            bNoInitAb = outbox.Publish(""noinit-ab""); // OUTBOX008
            bNoInitAb.WithHeader(""k"", ""v""); // OUTBOX008

            var bChainParen = outbox.Publish(""cp"");
            ((bChainParen)).WithHeader(""a"", ""b"");
            await bChainParen.WithTransaction(tx).StoreAsync();
        }
        public OutboxMessageBuilder<string> RetParen(OutboxMessageBuilder<string> b) => ((b)).WithHeader(""a"", ""b"");
    }
}";
        var diags = await AnalyzeAsync(analyzerSrc, extRef);
        var srcLines = analyzerSrc.Split('\n');
        var outbox001 = diags.Where(d => d.Id == "OUTBOX001").ToList();
        outbox001.Should().HaveCount(3); // MsgExplicitInt, InSourcePlainMsg, ExtNoAlias (NOT MsgExplicitGuid!)
        outbox001.Should().Contain(d => srcLines[d.Location.GetLineSpan().StartLinePosition.Line].Contains("class InSourcePlainMsg"));
        outbox001.Should().Contain(d => srcLines[d.Location.GetLineSpan().StartLinePosition.Line].Contains("Ext2.ExtNoAlias"));

        var outbox002 = diags.Where(d => d.Id == "OUTBOX002").ToList();
        outbox002.Should().HaveCount(2); // InSourcePlainMsg + ExtNoAlias
        outbox002.Should().Contain(d => srcLines[d.Location.GetLineSpan().StartLinePosition.Line].Contains("class InSourcePlainMsg"));
        outbox002.Should().Contain(d => srcLines[d.Location.GetLineSpan().StartLinePosition.Line].Contains("Ext2.ExtNoAlias"));
        diags.Where(d => d.Id == "OUTBOX003").Should().BeEmpty(); // ComputedPropConsumer satisfied!
        diags.Count(d => d.Id == "OUTBOX008").Should().Be(4); // bInNs + bInitAb + bNoInitAb= + bNoInitAb.WithHeader
    }

    [Fact]
    public async Task OutboxAnalyzers_TopLevelStatementsDispatchGuardsAndMultiWorkspaceCodeFixes_KillToOver95()
    {
        // 1. Top-level statements (OutputKind.ConsoleApplication) -> no BaseMethodDeclarationSyntax ancestor (L946, L140)
        var topLevelSrc = @"
using System.Threading.Tasks;
using EricksonLopez.Outbox;
IOutbox outbox = null!;
IOutboxTransactionContext tx = null!;
var bTopAbandoned = outbox.Publish(""top-ab"");
bTopAbandoned.WithHeader(""k"", ""v"");
var bTopTx = outbox.Publish(""top-tx"").WithTransaction(tx);
await bTopTx.StoreAsync();
" + CommonStubs.Replace("using System;\r\nusing System.Threading;\r\nusing System.Threading.Tasks;\r\n", string.Empty);

        using (var topWs = new AdhocWorkspace())
        {
            var refs = AppDomain.CurrentDomain.GetAssemblies()
                .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
                .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location))
                .ToList();
            var topProj = topWs.AddProject("TopProj", LanguageNames.CSharp)
                .WithCompilationOptions(new CSharpCompilationOptions(OutputKind.ConsoleApplication))
                .AddMetadataReferences(refs);
            var topDoc = topProj.AddDocument("Program.cs", topLevelSrc);
            var topComp = await topDoc.Project.GetCompilationAsync();
            var topDiags = await topComp!.WithAnalyzers(ImmutableArray.Create<DiagnosticAnalyzer>(new OutboxMessageAnalyzer(), new TransactionRequiredAnalyzer())).GetAnalyzerDiagnosticsAsync();
            topDiags.Count(d => d.Id == "OUTBOX008").Should().Be(1);
            topDiags.Where(d => d.Id == "OUTBOX010").Should().BeEmpty();
        }

        // 2. 3-step chained builder statement (L908), nested paren return (L1032), DispatchResult local fn/lambda/empty-return/empty-init/custom-wrapper
        var edgeSrc = CommonStubs + @"
namespace TestKillFinal {
    using EricksonLopez.Outbox;
    public struct CustomWrapper<T> { public CustomWrapper(T v) {} }

    public class LocalFnAndEmptyInitPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) {
            DispatchResult LocalHelper() => default; // local function MUST be skipped!
            Func<DispatchResult> lam = () => { return default; }; // lambda MUST be skipped!
            if (t == ""empty-ret"") return ValueTask.FromResult(DispatchResult.Ok());
            if (t == ""custom-wrap"") return (ValueTask<DispatchResult>)(object)new CustomWrapper<DispatchResult>(new DispatchResult());
            _ = LocalHelper();
            _ = lam;
            return ValueTask.FromResult(DispatchResult.Ok());
        }
    }

    public class EmptyInitInvalidPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) => ValueTask.FromResult(new DispatchResult() { });
    }

    public class ZeroArgValueTaskPublisher : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) => new ValueTask<DispatchResult>();
    }

    public sealed class DeepChainUser {
        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx) {
            var b3 = outbox.Publish(""deep"");
            b3.WithHeader(""1"", ""a"").WithHeader(""2"", ""b"").WithHeader(""3"", ""c"");
            await b3.WithTransaction(tx).StoreAsync();
        }

        public OutboxMessageBuilder<string> ReturnNestedParen(OutboxMessageBuilder<string> b) => (((b.WithHeader(""x"", ""y""))));
    }
}";
        var edgeDiags = await AnalyzeAsync(edgeSrc);
        edgeDiags.Where(d => d.Id == "OUTBOX008").Should().BeEmpty(); // 3-step chain recognized & paren return recognized!
        edgeDiags.Count(d => d.Id == "OUTBOX012").Should().Be(1); // ONLY EmptyInitInvalidPublisher (`new DispatchResult() { }`), NOT LocalFn/CustomWrapper/ZeroArgValueTask!

        // 3. OutboxMissingAliasCodeFixProvider: diagnostic SyntaxTree belongs to OTHER workspace (tests `?? contextDocument` fallback at L67!)
        using var wsOther = new AdhocWorkspace();
        var docOther = wsOther.AddProject("Other", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location))
            .AddDocument("Target.cs", "public class OrphanMsg {}");
        var treeOther = await docOther.GetSyntaxTreeAsync();
        var textOther = (await treeOther!.GetTextAsync()).ToString();
        var orphanSpan = new TextSpan(textOther.IndexOf("OrphanMsg", StringComparison.Ordinal), 9);

        using var wsCtx = new AdhocWorkspace();
        var docCtx = wsCtx.AddProject("Ctx", LanguageNames.CSharp)
            .AddMetadataReference(MetadataReference.CreateFromFile(typeof(object).Assembly.Location))
            .AddDocument("Target.cs", "public class OrphanMsg {}");
        var crossDiag = Diagnostic.Create(new DiagnosticDescriptor("OUTBOX001", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.Create(treeOther, orphanSpan));
        var crossActs = new List<CodeAction>();
        await new OutboxMissingAliasCodeFixProvider().RegisterCodeFixesAsync(new CodeFixContext(docCtx, crossDiag, (a, _) => crossActs.Add(a), CancellationToken.None));
        crossActs.Should().ContainSingle();

        // 4. OutboxMissingIdCodeFixProvider on single-line class `{ }` without newline trivia after `{` (kills L80)
        using (var singleWs = new AdhocWorkspace())
        {
            var singleRefs = AppDomain.CurrentDomain.GetAssemblies()
                .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
                .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location))
                .ToList();
            var singleDoc = singleWs.AddProject("SingleProj", LanguageNames.CSharp)
                .AddMetadataReferences(singleRefs)
                .AddDocument("Msg.cs", CommonStubs + "\r\npublic class SingleLineMsg { }");
            var singleText = (await (await singleDoc.GetSyntaxTreeAsync())!.GetTextAsync()).ToString();
            var singleSpan = new TextSpan(singleText.IndexOf("SingleLineMsg", StringComparison.Ordinal), "SingleLineMsg".Length);
            var singleDiag = Diagnostic.Create(new DiagnosticDescriptor("OUTBOX002", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.Create((await singleDoc.GetSyntaxTreeAsync())!, singleSpan));
            var singleActs = new List<CodeAction>();
            await new OutboxMissingIdCodeFixProvider().RegisterCodeFixesAsync(new CodeFixContext(singleDoc, singleDiag, (a, _) => singleActs.Add(a), CancellationToken.None));
            singleActs.Should().ContainSingle();
            var ops = await singleActs[0].GetOperationsAsync(CancellationToken.None);
            var changed = ops.OfType<ApplyChangesOperation>().Single().ChangedSolution;
            var fixedText = (await changed.GetDocument(singleDoc.Id)!.GetTextAsync()).ToString();
            fixedText.Should().Contain("SingleLineMsg {\r\n    public Guid Id { get; }");
        }

        // 5. External metadata ExtNoIdMsg (empty Locations) + [OutboxMessage(null!)] + foreign IOutboxMessageBuilder abandoned + non-Attribute InboxConsumer/IdempotentConsumer
        var extNoIdTree = CSharpSyntaxTree.ParseText("namespace ExtModels { public class ExtNoIdMsg {} }");
        var extNoIdComp = CSharpCompilation.Create(
            "ExtNoIdAsm",
            new[] { extNoIdTree },
            new[] { MetadataReference.CreateFromFile(typeof(object).Assembly.Location) },
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        using var extNoIdMs = new System.IO.MemoryStream();
        extNoIdComp.Emit(extNoIdMs).Success.Should().BeTrue();
        var extNoIdAsm = MetadataReference.CreateFromImage(extNoIdMs.ToArray());
        var moreSrc = CommonStubs + @"
namespace EricksonLopez.Inbox {
    public interface IInboxConsumer<T> {}
    public class IdempotentConsumerAttribute : Attribute {}
    public class InboxConsumer : Attribute {}
    public class IdempotentConsumer : Attribute {}
}
namespace ForeignBuilderAlt {
    public interface IOutboxMessageBuilder {
        IOutboxMessageBuilder WithHeader(string k, string v);
    }
    public sealed class Impl : IOutboxMessageBuilder {
        public IOutboxMessageBuilder WithHeader(string k, string v) => this;
    }
}
namespace TestMore {
    using EricksonLopez.Outbox;
    using EricksonLopez.Inbox;
    [OutboxMessage(null!)]
    public class NullAliasMsg { public Guid Id { get; } }
    [IdempotentConsumer]
    public class AttrConsumer1 : IInboxConsumer<string> {}
    [InboxConsumer]
    public class AttrConsumer2 : IInboxConsumer<string> {}
    [IdempotentConsumer]
    public class AttrConsumer3 : IInboxConsumer<string> {}
    public sealed class Caller {
        public async Task Run(IOutbox outbox, IOutboxTransactionContext tx) {
            await outbox.StoreAsync(new ExtModels.ExtNoIdMsg(), tx);
            await outbox.StoreAsync(new NullAliasMsg(), tx);
            var fb = new ForeignBuilderAlt.Impl().WithHeader(""a"", ""b"");
            _ = fb;
        }
    }
}";
        var moreDiags = await AnalyzeAsync(moreSrc, extNoIdAsm);
        moreDiags.Where(d => d.Id == "OUTBOX008").Should().BeEmpty();
        moreDiags.Where(d => d.Id == "OUTBOX006").Should().BeEmpty();
        moreDiags.Should().Contain(d => d.Id == "OUTBOX001");
        moreDiags.Should().Contain(d => d.Id == "OUTBOX002");

        // 6. Final targeted kills: OutboxMissingId comment preservation (L80), OutboxMissingAlias Location.None (L67),
        //    UnwrapFluentReceiver double-paren/chain (L1032, L1038), OutboxPublishExtensions (L355), identifier span (L377),
        //    parameter builder consumed (L813), standalone OutboxMessageBuilder without interface (L873), void return (L1435), Task<T> wrapper (L1474)
        using (var cmtWs = new AdhocWorkspace())
        {
            var cmtRefs = AppDomain.CurrentDomain.GetAssemblies()
                .Where(a => !a.IsDynamic && !string.IsNullOrWhiteSpace(a.Location))
                .Select(a => (MetadataReference)MetadataReference.CreateFromFile(a.Location))
                .ToList();
            var cmtDoc = cmtWs.AddProject("CmtProj", LanguageNames.CSharp)
                .AddMetadataReferences(cmtRefs)
                .AddDocument("Msg.cs", CommonStubs + "\r\npublic class CommentMsg { // keep-comment\r\n}");
            var cmtTree = await cmtDoc.GetSyntaxTreeAsync();
            var cmtText = (await cmtTree!.GetTextAsync()).ToString();
            var cmtSpan = new TextSpan(cmtText.IndexOf("CommentMsg", StringComparison.Ordinal), "CommentMsg".Length);
            var cmtDiag = Diagnostic.Create(new DiagnosticDescriptor("OUTBOX002", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.Create(cmtTree, cmtSpan));
            var cmtActs = new List<CodeAction>();
            await new OutboxMissingIdCodeFixProvider().RegisterCodeFixesAsync(new CodeFixContext(cmtDoc, cmtDiag, (a, _) => cmtActs.Add(a), CancellationToken.None));
            var cmtOps = await cmtActs[0].GetOperationsAsync(CancellationToken.None);
            var cmtChanged = cmtOps.OfType<ApplyChangesOperation>().Single().ChangedSolution;
            (await cmtChanged.GetDocument(cmtDoc.Id)!.GetTextAsync()).ToString().Should().Contain("// keep-comment");

            var noneResolved = await OutboxMissingAliasCodeFixProvider.ResolveTargetMessageTypeAsync(
                cmtDoc,
                Diagnostic.Create(new DiagnosticDescriptor("OUTBOX001", "t", "m", "Usage", DiagnosticSeverity.Error, true), Location.None),
                CancellationToken.None);
            noneResolved.Should().BeNull();
        }

        OutboxMessageAnalyzer.UnwrapFluentReceiver(SyntaxFactory.ParseExpression("((b))")).ToString().Should().Be("b");
        OutboxMessageAnalyzer.UnwrapFluentReceiver(SyntaxFactory.ParseExpression("b.WithHeader(\"a\",\"b\").WithHeader(\"c\",\"d\")")).ToString().Should().Be("b");

        var killerSrc10 = CommonStubs + @"
namespace EricksonLopez.Outbox {
    public static class OutboxPublishExtensions {
        public static ValueTask StoreAsync<T>(this object o, T msg, IOutboxTransactionContext tx) => default;
    }
}
namespace MyTaskNs {
    public sealed class Task<T> { public Task(T v) {} }
}
namespace FinalKill10 {
    using EricksonLopez.Outbox;
    public class TargetPlainNoAlias { }
    public sealed class EmptyRetPub : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) {
            return;
        }
    }
    public sealed class CustomTaskPub : IBrokerPublisher {
        public ValueTask<DispatchResult> PublishRawAsync(string t, byte[] p) =>
            (ValueTask<DispatchResult>)(object)new MyTaskNs.Task<DispatchResult>(default);
    }
    public sealed class ParamUser {
        public async Task Use(OutboxMessageBuilder<string> bParam, IOutboxTransactionContext tx) {
            bParam.WithHeader(""k"", ""v"");
            await bParam.WithTransaction(tx).StoreAsync();
            await OutboxPublishExtensions.StoreAsync(new object(), new TargetPlainNoAlias(), tx);
        }
    }
}";
        var k10Diags = await AnalyzeAsync(killerSrc10);
        k10Diags.Where(d => d.Id == "OUTBOX008").Should().BeEmpty();
        var o1Plain = k10Diags.Single(d => d.Id == "OUTBOX001");
        killerSrc10.Substring(o1Plain.Location.SourceSpan.Start, o1Plain.Location.SourceSpan.Length).Should().Be("TargetPlainNoAlias");
        var o12List = k10Diags.Where(d => d.Id == "OUTBOX012").ToList();
        o12List.Should().ContainSingle();
        killerSrc10.Substring(o12List[0].Location.SourceSpan.Start, o12List[0].Location.SourceSpan.Length).Should().Contain("MyTaskNs.Task");

        var standaloneBuilderSrc = @"
using System;
using System.Threading.Tasks;
namespace ForeignLocalIface {
    public interface IOutboxMessageBuilder { }
}
namespace EricksonLopez.Outbox {
    public interface IOutbox { }
    public interface IOutboxTransactionContext { }
    [AttributeUsage(AttributeTargets.Class)]
    public sealed class OutboxMessageAttribute : Attribute { public OutboxMessageAttribute(string a) {} }
    public sealed class OutboxMessageBuilder {
        public OutboxMessageBuilder WithHeader(string k, string v) => this;
    }
    public sealed class ForeignIfaceLocalImpl : ForeignLocalIface.IOutboxMessageBuilder { }
    public static class OutboxExtensions {
        public static ValueTask StoreAsync<T>(this IOutbox o, T msg, TestStandalone.MyStructTx tx) => default;
    }
}
namespace TestStandalone {
    using EricksonLopez.Outbox;
    public struct MyStructTx : IOutboxTransactionContext { }
    [OutboxMessage(""ok"")]
    public sealed class StructTxMsg { public Guid Id { get; } }
    public sealed class Runner {
        public async Task Run(IOutbox outbox) {
            new OutboxMessageBuilder().WithHeader(""a"", ""b"");
            var abandonedLocal = new OutboxMessageBuilder();
            var okForeignLocal = new ForeignIfaceLocalImpl();
            _ = abandonedLocal;
            _ = okForeignLocal;
            await outbox.StoreAsync(new StructTxMsg(), default);
        }
    }
}";
        var sbDiags = await AnalyzeAsync(standaloneBuilderSrc);
        sbDiags.Count(d => d.Id == "OUTBOX008").Should().Be(2);
        sbDiags.Should().ContainSingle(d => d.Id == "OUTBOX007");

        // Descriptor HelpLinkUri & Description invariants + IsSerializerRegistrationMethodName + IsInboxConsumerAttribute branches
        var msgAnalyzer = new OutboxMessageAnalyzer();
        msgAnalyzer.SupportedDiagnostics.Should().NotBeEmpty();
        foreach (var rule in msgAnalyzer.SupportedDiagnostics)
        {
            rule.HelpLinkUri.Should().Be($"https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#{rule.Id.ToLowerInvariant()}");
            rule.Description.ToString().Should().NotBeNullOrWhiteSpace();
            rule.Title.ToString().Should().NotBeNullOrWhiteSpace();
            rule.Category.Should().NotBeNullOrWhiteSpace();
        }

        var txAnalyzer = new TransactionRequiredAnalyzer();
        foreach (var rule in txAnalyzer.SupportedDiagnostics)
        {
            rule.HelpLinkUri.Should().Be($"https://github.com/ericksonlopezf/dotnet-outbox/blob/main/docs/analyzers.md#{rule.Id.ToLowerInvariant()}");
            rule.Description.ToString().Should().NotBeNullOrWhiteSpace();
        }

        var isSerMethod = typeof(OutboxMessageAnalyzer).GetMethod("IsSerializerRegistrationMethodName", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        ((bool)isSerMethod.Invoke(null, [null])!).Should().BeFalse();
        ((bool)isSerMethod.Invoke(null, [""])!).Should().BeFalse();
        ((bool)isSerMethod.Invoke(null, ["UseSerializer"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseGeneratedTypes"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseGeneratedTypesAndSerialization"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseProtobufSerializer"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseMessagePackSerializer"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseJsonSerializer"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseCustomAvroSerializer"])!).Should().BeTrue();
        ((bool)isSerMethod.Invoke(null, ["UseSomethingElse"])!).Should().BeFalse();
        ((bool)isSerMethod.Invoke(null, ["RegisterSerializer"])!).Should().BeFalse();

        var isInboxAttrMethod = typeof(OutboxMessageAnalyzer).GetMethod("IsInboxConsumerAttribute", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        ((bool)isInboxAttrMethod.Invoke(null, [null])!).Should().BeFalse();
        var attrTree = CSharpSyntaxTree.ParseText(@"
namespace EricksonLopez.Inbox {
    public sealed class InboxConsumerAttribute : System.Attribute {}
    public sealed class IdempotentConsumerAttribute : System.Attribute {}
    public sealed class InboxConsumer : System.Attribute {}
    public sealed class IdempotentConsumer : System.Attribute {}
    public sealed class OtherAttr : System.Attribute {}
}
namespace CustomNs {
    public sealed class InboxConsumerAttribute : System.Attribute {}
    public sealed class IdempotentConsumerAttribute : System.Attribute {}
    public sealed class UnrelatedAttribute : System.Attribute {}
}");
        var attrComp = CSharpCompilation.Create("AttrCheck", [attrTree], [MetadataReference.CreateFromFile(typeof(object).Assembly.Location)]);
        foreach (var fqn in new[]
        {
            "EricksonLopez.Inbox.InboxConsumerAttribute",
            "EricksonLopez.Inbox.IdempotentConsumerAttribute",
            "EricksonLopez.Inbox.InboxConsumer",
            "EricksonLopez.Inbox.IdempotentConsumer",
            "CustomNs.InboxConsumerAttribute",
            "CustomNs.IdempotentConsumerAttribute"
        })
        {
            var sym = attrComp.GetTypeByMetadataName(fqn);
            ((bool)isInboxAttrMethod.Invoke(null, [sym])!).Should().BeTrue(fqn);
        }
        ((bool)isInboxAttrMethod.Invoke(null, [attrComp.GetTypeByMetadataName("EricksonLopez.Inbox.OtherAttr")])!).Should().BeFalse();
        ((bool)isInboxAttrMethod.Invoke(null, [attrComp.GetTypeByMetadataName("CustomNs.UnrelatedAttribute")])!).Should().BeFalse();

        // Explicit interface IBrokerPublisher.PublishRawAsync + custom IOutboxMessageBuilder interface implementation
        var explicitPubSrc = CommonStubs + @"
namespace EricksonLopez.Outbox {
    public interface IOtherContract {
        ValueTask<DispatchResult> OtherAsync();
    }
}
namespace EricksonLopez.Outbox.Custom {
    public sealed class CustomBuilderImpl : EricksonLopez.Outbox.IOutboxMessageBuilder {
        public EricksonLopez.Outbox.IOutboxMessageBuilder WithTransaction(EricksonLopez.Outbox.IOutboxTransactionContext tx) => this;
        public EricksonLopez.Outbox.IOutboxMessageBuilder WithAmbientTransaction(EricksonLopez.Outbox.IOutboxTransactionContextAccessor acc) => this;
        public EricksonLopez.Outbox.IOutboxMessageBuilder WithHeader(string k, string v) => this;
        public ValueTask StoreAsync(CancellationToken ct = default) => default;
    }
}
namespace OtherNs {
    public sealed class ExplicitPub : EricksonLopez.Outbox.IBrokerPublisher, EricksonLopez.Outbox.IOtherContract {
        ValueTask<EricksonLopez.Outbox.DispatchResult> EricksonLopez.Outbox.IOtherContract.OtherAsync() => default;
        ValueTask<EricksonLopez.Outbox.DispatchResult> EricksonLopez.Outbox.IBrokerPublisher.PublishRawAsync(string topic, byte[] payload) => default;
    }
    public static class UseCustom {
        public static async Task Run(EricksonLopez.Outbox.Custom.CustomBuilderImpl b) {
            await b.StoreAsync();
        }
    }
}";
        var explicitDiags = await AnalyzeAsync(explicitPubSrc);
        explicitDiags.Should().ContainSingle(d => d.Id == "OUTBOX012");

        var isBuilderMethod = typeof(OutboxMessageAnalyzer).GetMethod("IsOutboxMessageBuilderType", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        var builderComp = CSharpCompilation.Create("BuilderCheck", [CSharpSyntaxTree.ParseText(explicitPubSrc)], [MetadataReference.CreateFromFile(typeof(object).Assembly.Location)]);
        ((bool)isBuilderMethod.Invoke(null, [builderComp.GetTypeByMetadataName("EricksonLopez.Outbox.Custom.CustomBuilderImpl")])!).Should().BeTrue();
        ((bool)isBuilderMethod.Invoke(null, [builderComp.GetTypeByMetadataName("EricksonLopez.Outbox.IOtherContract")])!).Should().BeFalse();
        ((bool)isBuilderMethod.Invoke(null, [builderComp.GetTypeByMetadataName("OtherNs.ExplicitPub")])!).Should().BeFalse();
    }
}
