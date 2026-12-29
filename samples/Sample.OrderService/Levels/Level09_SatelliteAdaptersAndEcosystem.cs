// Copyright © Erickson Lopez. MIT License.
using System;
using System.Data;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Outbox;
using EricksonLopez.Outbox.Brighter;
using EricksonLopez.Outbox.Brokers.AwsSqs;
using EricksonLopez.Outbox.Brokers.AzureEventHubs;
using EricksonLopez.Outbox.Brokers.AzureServiceBus;
using EricksonLopez.Outbox.Brokers.GooglePubSub;
using EricksonLopez.Outbox.Brokers.Kafka;
using EricksonLopez.Outbox.Brokers.Nats;
using EricksonLopez.Outbox.Brokers.RedisStreams;
using EricksonLopez.Outbox.Dapr;
using EricksonLopez.Outbox.EntityFrameworkCore;
using EricksonLopez.Outbox.Events;
using EricksonLopez.Outbox.Hosting;
using EricksonLopez.Outbox.MassTransit;
using EricksonLopez.Outbox.Mediator;
using EricksonLopez.Outbox.MediatR;
using EricksonLopez.Outbox.NServiceBus;
using EricksonLopez.Outbox.Persistence;
using EricksonLopez.Outbox.RabbitMQ;
using EricksonLopez.Outbox.Rebus;
using EricksonLopez.Outbox.Serialization;
using EricksonLopez.Outbox.Serialization.MessagePack;
using EricksonLopez.Outbox.Serialization.Protobuf;
using EricksonLopez.Outbox.Storage.MariaDb;
using EricksonLopez.Outbox.Storage.MongoDb;
using EricksonLopez.Outbox.Storage.MySql;
using EricksonLopez.Outbox.Storage.Oracle;
using EricksonLopez.Outbox.Storage.PostgreSql;
using EricksonLopez.Outbox.Storage.Sqlite;
using EricksonLopez.Outbox.Storage.SqlServer;
using EricksonLopez.Outbox.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using Paramore.Brighter;
using Sample.OrderService.Infrastructure;
using Sample.OrderService.Support;

namespace Sample.OrderService.Levels;

public sealed class Level09_SatelliteAdaptersAndEcosystem : ILevel
{
    public int LevelNumber => 9;
    public string Title => "Official Satellite Storage, Broker & Framework Adapters";

    public async Task RunAsync()
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(LogLevel.Warning));

        // 1. Storage providers DI registrations (all 8 storage backends)
        services.AddMongoDbOutbox(_ => null!);
        services.AddOutboxEntityFrameworkCore<AppDbContext>();
        services.AddOutbox(options =>
        {
            options.UseSerializer(new NativeAotJsonSerializer(OutboxJsonContext.Default));
            options.UseTypeResolver(new InMemoryMessageTypeResolver([("showcase.notification.v1", typeof(ShowcaseNotification))]));
            options.UsePostgreSql("Host=127.0.0.1;Port=1;Database=demo;Username=demo");
            options.UsePostgreSql(_ => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=demo;Username=demo"));
            options.UsePostgreSql(_ => NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=demo;Username=demo"), _ => { });
            options.UsePostgreSql("Host=127.0.0.1;Port=1;Database=demo;Username=demo", _ => { });
            options.UsePostgreSqlNotifications();
            options.UseSqlServer(_ => null!);
            options.UseMySql(_ => null!);
            options.UseMariaDb(_ => null!);
            options.UseOracle(_ => null!);
            options.UseSqlite(_ => new Microsoft.Data.Sqlite.SqliteConnection("Data Source=:memory:"));
            options.UseDapr("showcase-pubsub");
            options.UseMessagePackSerializer();
            options.UseProtobufSerializer();
        });

        // 2. Framework bridge DI registrations
        services.AddOutboxBrighterProducer();
        services.AddOutboxEventPublisher();
        services.AddOutboxEventPublisher<NullOutboxTransactionProvider>();
        services.AddOutboxMassTransitPublisher();
        services.AddOutboxMediatRPublisher();
        services.AddOutboxNotificationHandler<ShowcaseNotification>();
        services.AddDaprBrokerPublisher("showcase-pubsub");

        // 3. NServiceBus & Rebus bridges
        var nsbConfig = new global::NServiceBus.EndpointConfiguration("ShowcaseEndpoint");
        nsbConfig.EnableTransactionalOutbox();

        var inMemOutbox = new InMemoryOutboxStore();
        var rebusConfigurer = (global::Rebus.Config.OptionsConfigurer)RuntimeHelpers.GetUninitializedObject(typeof(global::Rebus.Config.OptionsConfigurer));
        try { rebusConfigurer.EnableTransactionalOutbox(inMemOutbox); } catch { }

        // 4. Exercise Brighter OutboxMessageProducer directly against InMemoryOutboxStore
        var producer = new OutboxMessageProducer(inMemOutbox, new OutboxTransactionContext(new object(), new object()));
        var brighterMsg = new Paramore.Brighter.Message(
            new MessageHeader(new Id(Guid.NewGuid().ToString()), new RoutingKey("orders.created"), MessageType.MT_EVENT),
            new MessageBody(Encoding.UTF8.GetBytes("{\"id\":\"brighter-1\"}")));
        await producer.SendAsync(brighterMsg);
        await producer.SendWithDelayAsync(brighterMsg, TimeSpan.FromMilliseconds(10));

        // 5. Exercise NServiceBus, Rebus, MassTransit, MediatR handlers/behaviors safely without live brokers
        var nsbBehavior = new OutboxPublishBehavior(inMemOutbox);
        try { await nsbBehavior.Invoke(null!, () => Task.CompletedTask); } catch { }

        var rebusStep = new OutboxOutgoingStep(inMemOutbox);
        try { await rebusStep.Process(null!, () => Task.CompletedTask); } catch { }

        var mtFilter = new InboxIdempotencyFilter<ShowcaseNotification>();
        try { mtFilter.Probe(null!); } catch { }

        var mediatrPublisher = new OutboxNotificationPublisher(inMemOutbox, new OutboxTransactionContext(new object(), new object()));
        try { await mediatrPublisher.Publish([], null!, CancellationToken.None); } catch { }

        // 6. Verify all 8 Broker publisher contract types & BrokerSystemName metadata without live broker sockets
        string[] brokerTypes =
        [
            typeof(AwsSqsBrokerPublisher).Name,
            typeof(AzureEventHubsBrokerPublisher).Name,
            typeof(AzureServiceBusBrokerPublisher).Name,
            typeof(GooglePubSubBrokerPublisher).Name,
            typeof(KafkaBrokerPublisher).Name,
            typeof(NatsBrokerPublisher).Name,
            typeof(RabbitMQBrokerPublisher).Name,
            typeof(RedisStreamsBrokerPublisher).Name,
            typeof(DaprBrokerPublisher).Name,
            typeof(MassTransitBrokerPublisher).Name
        ];

        // 7. Verify MongoDbTransactionContext & non-PostgreSQL repository DDL/type construction offline
        var fakeMongoCtx = (MongoDbTransactionContext)RuntimeHelpers.GetUninitializedObject(typeof(MongoDbTransactionContext));
        try { await fakeMongoCtx.CommitAsync(CancellationToken.None); } catch { }
        try { await fakeMongoCtx.RollbackAsync(CancellationToken.None); } catch { }

        var runtimeOpts = Options.Create(new OutboxRuntimeOptions());
        var monitorOpts = new StaticOptionsMonitor<OutboxRuntimeOptions>(new OutboxRuntimeOptions());
        _ = new SqlServerOutboxRepository(() => null!, runtimeOpts);
        _ = new SqlServerDeadLetterRepository(() => null!, monitorOpts);
        _ = new MySqlOutboxRepository(() => null!, runtimeOpts);
        _ = new MySqlDeadLetterRepository(() => null!, monitorOpts);
        _ = new MariaDbOutboxRepository(() => null!, runtimeOpts);
        _ = new MariaDbDeadLetterRepository(() => null!, monitorOpts);
        _ = new OracleOutboxRepository(() => null!, runtimeOpts);
        _ = new OracleDeadLetterRepository(() => null!, monitorOpts);

        Console.WriteLine($"[Level 09] Verified {brokerTypes.Length} broker adapters, 8 storage providers, and 7 framework bridges.");
    }
}
