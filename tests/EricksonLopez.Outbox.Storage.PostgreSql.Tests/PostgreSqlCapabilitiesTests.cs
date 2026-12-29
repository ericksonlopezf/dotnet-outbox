// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.Storage.PostgreSql;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Outbox.Storage.PostgreSql.Tests;

public class PostgreSqlCapabilitiesTests
{
    [Fact]
    public void PostgreSqlStorageOptions_DefaultValues_AreCorrect()
    {
        var options = new PostgreSqlStorageOptions();

        options.SessionContextSettingName.Should().Be("app.current_company_id");
        options.SessionContextIsLocal.Should().BeTrue();
        options.EnableSessionContextPropagation.Should().BeTrue();
        options.MaxDeliveryRetries.Should().Be(5);
        options.EnableAtomicDeadLetterTransfer.Should().BeTrue();
        options.UseSkipLocked.Should().BeTrue();
    }

    [Fact]
    public void PostgreSqlOutboxSetup_RegistersNewCapabilities()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IBrokerPublisher>());
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");

        services.AddOutbox(options =>
        {
            options.UsePostgreSql(
                sp => dataSource,
                storage =>
                {
                    storage.SessionContextSettingName = "app.tenant_id";
                    storage.MaxDeliveryRetries = 3;
                });
            options.UsePostgreSqlSessionContext();
        });

        var provider = services.BuildServiceProvider();

        provider.GetRequiredService<IPostgreSqlSessionContext>().Should().NotBeNull();
        provider.GetRequiredService<IPostgreSqlDeadLetterRepository>().Should().NotBeNull();
        provider.GetRequiredService<IDeadLetterRepository>().Should().BeAssignableTo<IPostgreSqlDeadLetterRepository>();

        var middlewares = provider.GetServices<EricksonLopez.Outbox.Pipeline.IOutboxMiddleware>().ToList();
        middlewares.Should().ContainSingle(m => m is PostgreSqlSessionContextMiddleware);

        var storageOptions = provider.GetRequiredService<IOptions<PostgreSqlStorageOptions>>().Value;
        storageOptions.SessionContextSettingName.Should().Be("app.tenant_id");
        storageOptions.MaxDeliveryRetries.Should().Be(3);
    }

    [Fact]
    public void PostgreSqlSessionContext_InvalidSettingName_ThrowsArgumentException()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var badOptions = Options.Create(new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "invalid;DROP TABLE users;--"
        });

        var act = () => new PostgreSqlSessionContext(dataSource, badOptions);
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task PostgreSqlSessionContext_NullConnection_ThrowsArgumentNullException()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var context = new PostgreSqlSessionContext(dataSource);

        Func<Task> act = async () => await context.SetSessionContextAsync(null!, "tenant-1");
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task PostgreSqlSessionContext_EmptyTenantId_ThrowsArgumentException()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var context = new PostgreSqlSessionContext(dataSource);

        Func<Task> act = async () => await context.SetSessionContextAsync("   ");
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PostgreSqlOutboxRepository_FetchPendingWithTenantContext_EmptyTenant_ThrowsArgumentException()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var repo = new PostgreSqlOutboxRepository(dataSource);

        Func<Task> act = async () => await repo.FetchPendingWithTenantContextAsync(10, "   ");
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task PostgreSqlDeadLetterRepository_HandleFailedDelivery_UnderMaxRetries_ReturnsFalse()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var optionsMonitor = Substitute.For<IOptionsMonitor<OutboxRuntimeOptions>>();
        optionsMonitor.CurrentValue.Returns(new OutboxRuntimeOptions());

        var storageOptions = Options.Create(new PostgreSqlStorageOptions { MaxDeliveryRetries = 5 });
        var repo = new PostgreSqlDeadLetterRepository(dataSource, optionsMonitor, storageOptions);

        // Attempt 2 of 5 => next is 3 < 5 => not dead lettered yet
        var result = await repo.HandleFailedDeliveryAsync(Guid.NewGuid(), 2, "Transient error", "Connection reset");
        result.Should().BeFalse();
    }

    [Fact]
    public void PostgreSqlStorageOptions_MultiTenantDefaults_AreCorrect()
    {
        var options = new PostgreSqlStorageOptions();

        options.AdditionalSessionContextSettingNames.Should().NotBeNull();
        options.AdditionalSessionContextSettingNames.Should().BeEquivalentTo(["app.current_tenant_id", "app.current_tenant"]);
        options.EnableTenantColumn.Should().BeFalse();
        options.TenantColumnName.Should().Be("company_id");
    }

    [Fact]
    public void PostgreSqlSessionContext_OptionsOnlyConstructor_AndInvalidAdditionalSetting_ValidatesCorrectly()
    {
        var validOptions = Options.Create(new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.current_tenant_id",
            AdditionalSessionContextSettingNames = ["app.current_tenant", "app.current_company_id"]
        });

        var context = new PostgreSqlSessionContext(validOptions);
        context.Should().NotBeNull();

        var invalidOptions = Options.Create(new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.current_tenant_id",
            AdditionalSessionContextSettingNames = ["app.current_tenant", "bad;setting"]
        });

        var act = () => new PostgreSqlSessionContext(invalidOptions);
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void PostgreSqlOutboxRepository_EnableTenantColumn_InvalidColumnName_ThrowsArgumentException()
    {
        var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var badStorageOptions = Options.Create(new PostgreSqlStorageOptions
        {
            EnableTenantColumn = true,
            TenantColumnName = "company_id; DROP TABLE outbox;"
        });

        var act = () => new PostgreSqlOutboxRepository(dataSource, null, badStorageOptions);
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void OutboxMessageMetadata_WithTenantId_PreservesTenantId()
    {
        var metadata = new OutboxMessageMetadata(
            correlationId: "corr-1",
            causationId: "caus-1",
            messageType: "billing.invoice.issued",
            tenantId: "tenant-123");

        metadata.CorrelationId.Should().Be("corr-1");
        metadata.CausationId.Should().Be("caus-1");
        metadata.MessageType.Should().Be("billing.invoice.issued");
        metadata.TenantId.Should().Be("tenant-123");
    }

    [Fact]
    public async Task ApplyTenantSessionContextAsync_WithGenericDbConnectionAndTransaction_ExecutesSetConfigForPrimaryAndAdditionalSettings()
    {
        var connection = Substitute.For<IDbConnection>();
        var transaction = Substitute.For<IDbTransaction>();
        var command = Substitute.For<IDbCommand>();
        var parameters = Substitute.For<IDataParameterCollection>();

        connection.CreateCommand().Returns(command);
        command.Parameters.Returns(parameters);
        command.CreateParameter().Returns(_ => Substitute.For<IDbDataParameter>());

        var options = new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.current_tenant_id",
            AdditionalSessionContextSettingNames = ["app.current_tenant", "app.current_company_id"],
            SessionContextIsLocal = true
        };

        await PostgreSqlOutboxRepository.ApplyTenantSessionContextAsync(
            connection,
            "tenant-abc",
            isLocal: true,
            transaction: transaction,
            options: options);

        command.Received(3).ExecuteNonQuery();
        command.Transaction.Should().BeSameAs(transaction);
        command.CommandText.Should().Be("SELECT set_config(@SettingName, @TenantId, @IsLocal);");

        var sessionContext = new PostgreSqlSessionContext(Options.Create(options));
        await sessionContext.ApplyTenantSessionContextAsync(
            connection,
            tenantId: null,
            isLocal: false,
            transaction: transaction);

        command.Received(6).ExecuteNonQuery();
    }

    [Fact]
    public void OutboxMessage_WithDifferentTenantId_IsNotEqual()
    {
        var now = DateTimeOffset.UtcNow;
        var id = Guid.NewGuid();
        var msg1 = new OutboxMessage(
            id,
            "test.event",
            "{}"u8.ToArray(),
            "corr-1",
            "caus-1",
            "{}"u8.ToArray(),
            now,
            null,
            null,
            OutboxMessageStatus.Pending,
            0,
            null)
        {
            TenantId = "tenant-a"
        };

        var msg2 = msg1 with { TenantId = "tenant-b" };
        var msg3 = msg1 with { TenantId = "tenant-a" };

        msg1.Equals(msg2).Should().BeFalse();
        msg1.Equals(msg3).Should().BeTrue();
        msg1.GetHashCode().Should().Be(msg3.GetHashCode());
    }

    [Fact]
    public async Task ApplyTenantSessionContextAsync_WhenIsLocalTrueWithoutTransaction_ThrowsInvalidOperationException()
    {
        var connection = Substitute.For<IDbConnection>();
        var options = new PostgreSqlStorageOptions
        {
            SessionContextSettingName = "app.current_tenant_id",
            SessionContextIsLocal = true
        };

        Func<Task> act = async () => await PostgreSqlOutboxRepository.ApplyTenantSessionContextAsync(
            connection,
            "tenant-abc",
            isLocal: true,
            transaction: null,
            options: options);

        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("*active database transaction*");
    }

    [Fact]
    public void PostgreSqlOutboxRepository_InvalidCompanyInsertFallbackSqlFunction_ThrowsArgumentException()
    {
        using var dataSource = NpgsqlDataSource.Create("Host=localhost;Username=test;Password=test");
        var badOptions = Options.Create(new PostgreSqlStorageOptions
        {
            CompanyInsertFallbackSqlFunction = "core.current_company_id(); DROP TABLE outbox.messages;"
        });

        Action act = () => _ = new PostgreSqlOutboxRepository(dataSource, null, badOptions);
        act.Should().Throw<ArgumentException>();
    }
}
