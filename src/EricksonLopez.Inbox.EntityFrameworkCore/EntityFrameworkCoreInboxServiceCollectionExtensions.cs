// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Inbox.EntityFrameworkCore;

/// <summary>
/// Provides dependency injection registration extensions for <see cref="EntityFrameworkCoreInboxStore{TDbContext}"/>.
/// </summary>
public static class EntityFrameworkCoreInboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="EntityFrameworkCoreInboxStore{TDbContext}"/> as the singleton <see cref="IInboxStore"/> implementation.
    /// </summary>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type mapping <see cref="InboxEntryEntity"/> via <see cref="InboxModelBuilderExtensions.MapInboxEntries"/>.</typeparam>
    /// <param name="services">The service collection.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddEntityFrameworkCoreInbox<TDbContext>(this IServiceCollection services)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddSingleton(sp => new EntityFrameworkCoreInboxStore<TDbContext>(
            sp,
            sp.GetService<TimeProvider>()));
        services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<EntityFrameworkCoreInboxStore<TDbContext>>());
        return services;
    }
}
