// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace EricksonLopez.Outbox.Storage.PostgreSql;

/// <summary>
/// Provides extension methods for configuring PostgreSQL outbox storage.
/// </summary>
public static class PostgreSqlOutboxSetup
{
    /// <summary>
    /// Configures the outbox to use PostgreSQL as the storage engine using the provided data source factory.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="dataSourceFactory">A factory delegate to provide an <see cref="NpgsqlDataSource"/> based on the <see cref="IServiceProvider"/>.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> or <paramref name="dataSourceFactory"/> is <see langword="null"/>.</exception>
    [CLSCompliant(false)]
    public static OutboxOptions UsePostgreSql(
        this OutboxOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory)
        => options.UsePostgreSql(dataSourceFactory, null);

    /// <summary>
    /// Configures the outbox to use PostgreSQL as the storage engine using the provided data source factory and storage options.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="dataSourceFactory">A factory delegate to provide an <see cref="NpgsqlDataSource"/> based on the <see cref="IServiceProvider"/>.</param>
    /// <param name="configureStorage">An optional action to configure PostgreSQL-specific storage options (SKIP LOCKED, session context, dead letter retries).</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> or <paramref name="dataSourceFactory"/> is <see langword="null"/>.</exception>
    [CLSCompliant(false)]
    public static OutboxOptions UsePostgreSql(
        this OutboxOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        Action<PostgreSqlStorageOptions>? configureStorage)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);

        options.Configure(services =>
        {
            if (configureStorage != null)
            {
                services.Configure(configureStorage);
            }
            else
            {
                services.AddOptions<PostgreSqlStorageOptions>();
            }

            services.AddSingleton(sp => dataSourceFactory(sp));
            services.AddSingleton<IOutboxRepository, PostgreSqlOutboxRepository>();
            services.AddSingleton<PostgreSqlOutboxRepository>();
            services.AddSingleton<IDeadLetterRepository, PostgreSqlDeadLetterRepository>();
            services.AddSingleton<IPostgreSqlDeadLetterRepository>(sp => (PostgreSqlDeadLetterRepository)sp.GetRequiredService<IDeadLetterRepository>());
            services.AddSingleton<IPostgreSqlSessionContext, PostgreSqlSessionContext>();
            // Register version validator to ensure PG >= 15
            services.AddHostedService<PostgreSqlVersionValidator>();
        });

        return options;
    }

    /// <summary>
    /// Configures the outbox to use PostgreSQL as the storage engine using the provided connection string.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="connectionString">The PostgreSQL connection string used to connect to the database.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or consists only of white-space characters.</exception>
    public static OutboxOptions UsePostgreSql(this OutboxOptions options, string connectionString)
        => options.UsePostgreSql(connectionString, null);

    /// <summary>
    /// Configures the outbox to use PostgreSQL as the storage engine using the provided connection string and storage options.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="connectionString">The PostgreSQL connection string used to connect to the database.</param>
    /// <param name="configureStorage">An optional action to configure PostgreSQL-specific storage options.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or consists only of white-space characters.</exception>
    public static OutboxOptions UsePostgreSql(
        this OutboxOptions options,
        string connectionString,
        Action<PostgreSqlStorageOptions>? configureStorage)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return options.UsePostgreSql(_ => NpgsqlDataSource.Create(connectionString), configureStorage);
    }

    /// <summary>
    /// Registers the <see cref="PostgreSqlSessionContextMiddleware"/> in the dispatch pipeline
    /// to propagate tenant context (<c>set_config('app.current_company_id', ...)</c>) to PostgreSQL sessions.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="configureStorage">An optional action to configure session context options.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    public static OutboxOptions UsePostgreSqlSessionContext(
        this OutboxOptions options,
        Action<PostgreSqlStorageOptions>? configureStorage = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.Configure(services =>
        {
            if (configureStorage != null)
            {
                services.Configure(configureStorage);
            }

            services.AddSingleton<EricksonLopez.Outbox.Pipeline.IOutboxMiddleware, PostgreSqlSessionContextMiddleware>();
        });

        return options;
    }

    /// <summary>
    /// Registers the <see cref="PostgresNotificationListener"/> background service to enable
    /// sub-millisecond wakeup latency via PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// When registered, a dedicated background connection subscribes to the <c>outbox_new_messages</c>
    /// channel. Each INSERT into the outbox table fires a trigger that sends a <c>NOTIFY</c>, waking
    /// the dispatcher immediately instead of waiting for the next polling interval.
    /// </para>
    /// <para>
    /// Prerequisites: The SQL trigger defined in <c>Outbox_DDL.sql</c> must be installed
    /// on the database. Execute after <see cref="UsePostgreSql(OutboxOptions, string)"/>.
    /// </para>
    /// <para>
    /// Optional: Not called automatically by <see cref="UsePostgreSql(OutboxOptions, string)"/>.
    /// If low-latency dispatch is not required (for example, when the polling interval is under 1 second),
    /// omit this call to avoid holding an additional dedicated idle database connection.
    /// </para>
    /// </remarks>
    /// <example>
    /// <code>
    /// services.AddOutbox(options =>
    /// {
    ///     options
    ///         .UsePostgreSql(connectionString)
    ///         .UsePostgreSqlNotifications()
    ///         .UseGeneratedTypes(MyJsonContext.Default);
    /// });
    /// </code>
    /// </example>
    /// <param name="options">The outbox options being configured.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for method chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    public static OutboxOptions UsePostgreSqlNotifications(this OutboxOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        options.Configure(services =>
        {
            services.AddHostedService<PostgresNotificationListener>();
        });

        return options;
    }

    /// <summary>
    /// Configures the outbox to use <see cref="RlsAwarePostgreSqlOutboxStorage"/> with dual <c>tenant_id</c> + <c>company_id</c>
    /// Row-Level Security (RLS) awareness and chunked batch persistence.
    /// </summary>
    /// <param name="options">The outbox options being configured.</param>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <param name="configureStorage">Optional storage options customization.</param>
    /// <returns>The original <see cref="OutboxOptions"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> or <paramref name="connectionString"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> is empty or consists only of white-space characters.</exception>
    public static OutboxOptions UseRlsAwarePostgreSql(
        this OutboxOptions options,
        string connectionString,
        Action<PostgreSqlStorageOptions>? configureStorage = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        options.UsePostgreSql(connectionString, storage =>
        {
            storage.EnableTenantColumn = true;
            storage.TenantColumnName = "tenant_id";
            storage.TenantColumnIsUuid = true;
            storage.EnableCompanyColumn = true;
            storage.CompanyColumnName = "company_id";
            storage.CompanyColumnIsUuid = true;
            configureStorage?.Invoke(storage);
        });

        options.Configure(services =>
        {
            services.AddSingleton<RlsAwarePostgreSqlOutboxStorage>();
            services.AddSingleton<IOutboxRepository>(sp => sp.GetRequiredService<RlsAwarePostgreSqlOutboxStorage>());
        });

        return options;
    }
}



