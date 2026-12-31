using System.Collections.Concurrent;
using InterBus.Extensions;
using InterBus.InMemory.Extensions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TickerQ.DependencyInjection;
using TickerQ.EntityFrameworkCore.Customizer;
using TickerQ.EntityFrameworkCore.DependencyInjection;
using TickerQ.Utilities.Entities;
using Xunit;

namespace InterBus.TickerQ.Tests;

[Collection(nameof(TickerQSchedulerTests))]
public sealed class TransactionalTickerQSchedulerTests
{
    private const string LicensePathVariable = "INTERBUS_TICKERQ_LICENSE_PATH";
    private static string? LicensePath => Environment.GetEnvironmentVariable(LicensePathVariable);
    public static bool HasLicense => !string.IsNullOrWhiteSpace(LicensePath);

    [Fact]
    public Task CommitPersistsBusinessDataAndSchedulesTogetherAndRollbackDiscardsBoth() =>
        VerifyTransactionsAsync(licensePath: null);

    [Fact(Skip = "Set INTERBUS_TICKERQ_LICENSE_PATH to exercise job delivery.",
        SkipUnless = nameof(HasLicense))]
    public Task OnlyCommittedSchedulesDeliver() => VerifyTransactionsAsync(Path.GetFullPath(LicensePath!));

    [Fact]
    public async Task TransactionalSchedulingWithInMemoryStorageThrows()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        using var host = CreateHost(new Deliveries(), databasePath: null, licensePath: null);
        await using var scope = host.Services.CreateAsyncScope();
        var scheduler = scope.ServiceProvider.GetRequiredService<IScheduler>();

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            scheduler.SchedulePublishAsync(new OrderCreated(Guid.NewGuid(), Guid.NewGuid()),
                DateTimeOffset.UtcNow, cancellationToken));
        Assert.Contains("UseApplicationDbContext", exception.Message);
    }

    private static async Task VerifyTransactionsAsync(string? licensePath)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        var cancellationToken = timeout.Token;
        var directory = Directory.CreateTempSubdirectory("interbus-tickerq-");
        var deliveries = new Deliveries();
        try
        {
            using var host = CreateHost(deliveries, Path.Combine(directory.FullName, "orders.db"), licensePath);
            await using (var scope = host.Services.CreateAsyncScope())
                await scope.ServiceProvider.GetRequiredService<OrdersDbContext>().Database.EnsureCreatedAsync(cancellationToken);

            try
            {
                await host.StartAsync(cancellationToken);
                var rolledBack = await ScheduleOrderAsync(host.Services, deliveries, commit: false, cancellationToken);
                var committed = await ScheduleOrderAsync(host.Services, deliveries, commit: true, cancellationToken);

                if (licensePath is not null)
                {
                    Assert.Equal(committed.OrderId, await deliveries.For(committed.PublishId).Task.WaitAsync(cancellationToken));
                    Assert.Equal(committed.OrderId, await deliveries.For(committed.SendId).Task.WaitAsync(cancellationToken));
                }

                await using var verification = host.Services.CreateAsyncScope();
                var db = verification.ServiceProvider.GetRequiredService<OrdersDbContext>();
                Assert.Equal(committed.OrderId, await db.Orders.Select(order => order.Id).SingleAsync(cancellationToken));
                var persisted = await db.Set<TimeTickerEntity>().Select(ticker => ticker.Id).ToListAsync(cancellationToken);
                Assert.Equal(2, persisted.Count);
                Assert.Contains(committed.PublishScheduleId, persisted);
                Assert.Contains(committed.SendScheduleId, persisted);
                Assert.False(deliveries.For(rolledBack.PublishId).Task.IsCompleted);
                Assert.False(deliveries.For(rolledBack.SendId).Task.IsCompleted);
            }
            finally
            {
                using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                await host.StopAsync(shutdown.Token);
            }
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    private static async Task<ScheduledOrder> ScheduleOrderAsync(IServiceProvider services, Deliveries deliveries,
        bool commit, CancellationToken cancellationToken)
    {
        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var scheduler = scope.ServiceProvider.GetRequiredService<IScheduler>();
        await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);
        var order = new Order { Id = Guid.NewGuid() };
        var publish = new OrderCreated(order.Id, Guid.NewGuid());
        var send = new OrderCreated(order.Id, Guid.NewGuid());
        db.Orders.Add(order);

        var due = DateTimeOffset.UtcNow;
        var publishId = Guid.Parse((await scheduler.SchedulePublishAsync(publish, due, cancellationToken))!);
        var sendId = Guid.Parse((await scheduler.ScheduleSendAsync<OrderConsumer, OrderCreated>(send, due, cancellationToken))!);

        Assert.Equal(2, db.ChangeTracker.Entries<TimeTickerEntity>().Count(entry => entry.State == EntityState.Added));
        await db.SaveChangesAsync(cancellationToken);
        Assert.False(deliveries.For(publish.DeliveryId).Task.IsCompleted);
        Assert.False(deliveries.For(send.DeliveryId).Task.IsCompleted);

        if (commit)
            await transaction.CommitAsync(cancellationToken);
        else
            await transaction.RollbackAsync(cancellationToken);

        return new ScheduledOrder(order.Id, publish.DeliveryId, send.DeliveryId, publishId, sendId);
    }

    private static IHost CreateHost(Deliveries deliveries, string? databasePath, string? licensePath)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(deliveries);
        builder.Services.AddInterBus(bus =>
        {
            bus.AddInMemoryTransport();
            bus.AddScheduling(scheduler => scheduler.AddTransactionalTickerQScheduler());
            bus.RegisterConsumer<OrderConsumer>(consumer => consumer.Consumes<OrderConsumer, OrderCreated>());
        });
        if (databasePath is not null)
            builder.Services.AddDbContext<OrdersDbContext>(db => db.UseSqlite($"Data Source={databasePath};Pooling=False"));

        builder.Services.AddTickerQ(options =>
        {
            options.MinPollingInterval = TimeSpan.FromMilliseconds(50);
            options.UseApplicationNamespace("interbus-tickerq-transactional-tests");
            if (licensePath is null)
                options.DisableBackgroundServices();
            else
                options.UseLicense(licensePath);
            if (databasePath is not null)
                options.AddOperationalStore(store =>
                    store.UseApplicationDbContext<OrdersDbContext>(ConfigurationType.UseModelCustomizer));
        });

        var host = builder.Build();
        host.UseTickerQ();
        return host;
    }

    private sealed record ScheduledOrder(Guid OrderId, Guid PublishId, Guid SendId, Guid PublishScheduleId, Guid SendScheduleId);

    private sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
    {
        public DbSet<Order> Orders => Set<Order>();
    }

    private sealed class Order
    {
        public Guid Id { get; init; }
    }

    internal sealed record OrderCreated(Guid OrderId, Guid DeliveryId);

    internal sealed class Deliveries
    {
        private readonly ConcurrentDictionary<Guid, TaskCompletionSource<Guid>> _messages = new();

        public TaskCompletionSource<Guid> For(Guid id) =>
            _messages.GetOrAdd(id, _ => new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    internal sealed class OrderConsumer(Deliveries deliveries) : IConsumer<OrderCreated>
    {
        public Task Consume(OrderCreated message, IConsumeContext context, CancellationToken cancellationToken = default)
        {
            deliveries.For(message.DeliveryId).TrySetResult(message.OrderId);
            return Task.CompletedTask;
        }
    }
}
