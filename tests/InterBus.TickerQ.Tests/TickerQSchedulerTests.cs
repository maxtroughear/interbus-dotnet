using InterBus.Extensions;
using InterBus.InMemory.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using TickerQ.Caching.StackExchangeRedis.DependencyInjection;
using TickerQ.DependencyInjection;
using TickerQ.Utilities.Entities;
#if TICKERQ_OPEN_SOURCE
using TickerQ.Utilities.Enums;
using TickerQ.Utilities.Interfaces;
#else
using TickerQ.Utilities.Interfaces.Managers;
#endif
using Xunit;

namespace InterBus.TickerQ.Tests;

[Collection(nameof(TickerQSchedulerTests))]
public sealed class TickerQSchedulerTests
{
    private const string RedisVariable = "INTERBUS_TICKERQ_CUTOVER_REDIS";
    private const string DrainComplete = "TickerQ 10.4.0 backlog drained and host stopped";
    private const string StatePathVariable = "INTERBUS_TICKERQ_CUTOVER_STATE";
    private static string? Redis => Environment.GetEnvironmentVariable(RedisVariable);
    private static string? StatePath => Environment.GetEnvironmentVariable(StatePathVariable);
#if TICKERQ_OPEN_SOURCE
    public static bool CanRunInMemory => string.IsNullOrWhiteSpace(Redis);
    public static bool CanRunCutover => !CanRunInMemory;
#else
    private const string LicensePathVariable = "INTERBUS_TICKERQ_LICENSE_PATH";
    private const string ApplicationNamespace = "interbus-tickerq-tests";
    private static string? LicensePath => Environment.GetEnvironmentVariable(LicensePathVariable);
    private static bool HasLicensePath => !string.IsNullOrWhiteSpace(LicensePath);

    public static bool CanRunInMemory => HasLicensePath && string.IsNullOrWhiteSpace(Redis);
    public static bool CanRunCutover => HasLicensePath && !string.IsNullOrWhiteSpace(Redis);
#endif

    [Fact(Skip = "Run without Redis cutover settings. TickerQ 10.6.1 also needs INTERBUS_TICKERQ_LICENSE_PATH.",
        SkipUnless = nameof(CanRunInMemory))]
    public Task ScheduledPublishAndSendAreDeliveredAndCancelledSendIsRemoved() => VerifySchedulingAsync();

    private static async Task VerifySchedulingAsync(string? redis = null)
    {
        using var timeout = CreateTestTimeout();
        var cancellationToken = timeout.Token;
        var tracker = new IntegrationMessageTracker();
        using var host = CreateHost(tracker, redis);

        try
        {
            await host.StartAsync(cancellationToken);
            await using var scope = host.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var scheduler = services.GetRequiredService<IScheduler>();
            var cancelled = new IntegrationMessage(Guid.NewGuid(), "cancelled");
            var published = new IntegrationMessage(Guid.NewGuid(), "published");
            var sent = new IntegrationMessage(Guid.NewGuid(), "sent");

            var cancelledId = await ScheduleFutureSendAsync(scheduler, cancelled, cancellationToken);
            var stored = await GetTickerAsync(services, cancelledId, cancellationToken);
            Assert.NotNull(stored);
            Assert.Equal("TickerQDeliverFunction", stored.Function);

            await scheduler.CancelAsync(cancelledId.ToString(), cancellationToken);
            Assert.Null(await GetTickerAsync(services, cancelledId, cancellationToken));

            await scheduler.SchedulePublishAsync(published, DateTimeOffset.UtcNow, cancellationToken);
            await scheduler.ScheduleSendAsync<IntegrationMessageConsumer, IntegrationMessage>(
                sent, DateTimeOffset.UtcNow, cancellationToken);

            Assert.Equal(published, await tracker.Published.Task.WaitAsync(cancellationToken));
            Assert.Equal(sent, await tracker.Sent.Task.WaitAsync(cancellationToken));
        }
        finally
        {
            await StopHostAsync(host);
        }
    }

    [Fact(Skip = "Set INTERBUS_TICKERQ_CUTOVER_REDIS to an empty standalone Redis database. "
        + "TickerQ 10.6.1 also needs INTERBUS_TICKERQ_LICENSE_PATH.", SkipUnless = nameof(CanRunCutover))]
#if TICKERQ_OPEN_SOURCE
    public async Task DrainLegacyRedisBacklogAndStopHost()
#else
    public async Task ScheduleOnFreshRedisAfterLegacyHostStops()
#endif
    {
        using var timeout = CreateTestTimeout();
        var cancellationToken = timeout.Token;
        var path = StatePath ?? throw new InvalidOperationException($"Set {StatePathVariable} to a new cutover state file.");
        var redis = Redis!;
#if TICKERQ_OPEN_SOURCE
        Assert.False(File.Exists(path), "Use a new state file for each cutover.");
        await AssertEmptyRedisAsync(redis, cancellationToken);

        var tracker = new IntegrationMessageTracker();
        using var host = CreateHost(tracker, redis);
        try
        {
            await host.StartAsync(cancellationToken);
            await using var scope = host.Services.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var scheduler = services.GetRequiredService<IScheduler>();
            var published = new IntegrationMessage(Guid.NewGuid(), "published");
            var sent = new IntegrationMessage(Guid.NewGuid(), "sent");
            var dueAt = DateTimeOffset.UtcNow.AddSeconds(5);
            var publishId = Guid.Parse((await scheduler.SchedulePublishAsync(published, dueAt, cancellationToken))!);
            var sendId = Guid.Parse((await scheduler.ScheduleSendAsync<IntegrationMessageConsumer, IntegrationMessage>(
                sent, dueAt, cancellationToken))!);

            var publishTicker = await GetTickerAsync(services, publishId, cancellationToken);
            var sendTicker = await GetTickerAsync(services, sendId, cancellationToken);
            Assert.NotNull(publishTicker);
            Assert.NotNull(sendTicker);
            Assert.Equal(TickerStatus.Idle, publishTicker.Status);
            Assert.Equal(TickerStatus.Idle, sendTicker.Status);

            Assert.Equal(published, await tracker.Published.Task.WaitAsync(cancellationToken));
            Assert.Equal(sent, await tracker.Sent.Task.WaitAsync(cancellationToken));
            await WaitUntilAsync(async () =>
                await IsDeliveredAsync(publishId) && await IsDeliveredAsync(sendId),
                timeoutMs: 5000, cancellationToken: cancellationToken);
            Assert.True(await IsDeliveredAsync(publishId), "The legacy publish did not reach a successful terminal state.");
            Assert.True(await IsDeliveredAsync(sendId), "The legacy send did not reach a successful terminal state.");

            async Task<bool> IsDeliveredAsync(Guid id) =>
                (await GetTickerAsync(services, id, cancellationToken))?.Status is TickerStatus.Done or TickerStatus.DueDone;
        }
        finally
        {
            await StopHostAsync(host);
        }

        await File.WriteAllTextAsync(path, DrainComplete, cancellationToken);
#else
        Assert.Equal(DrainComplete, await File.ReadAllTextAsync(path, cancellationToken));
        await AssertEmptyRedisAsync(redis, cancellationToken);
        await VerifySchedulingAsync(redis);
#endif
    }

    private static async Task AssertEmptyRedisAsync(string redis, CancellationToken cancellationToken)
    {
        await using var connection = await ConnectionMultiplexer.ConnectAsync(redis).WaitAsync(cancellationToken);
        var count = await connection.GetDatabase().ExecuteAsync("DBSIZE").WaitAsync(cancellationToken);
        Assert.True((long)count == 0, "Use an empty Redis database for each cutover phase.");
    }

    private static IHost CreateHost(IntegrationMessageTracker tracker, string? redis = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(tracker);
        builder.Services.AddInterBus(bus =>
        {
            bus.AddInMemoryTransport();
            bus.AddScheduling(scheduler => scheduler.Directly().AddTickerQScheduler());
            bus.RegisterConsumer<IntegrationMessageConsumer>(consumer =>
                consumer.Consumes<IntegrationMessageConsumer, IntegrationMessage>());
        });
        builder.Services.AddTickerQ(options =>
        {
            options.MinPollingInterval = TimeSpan.FromMilliseconds(50);
#if TICKERQ_OPEN_SOURCE
            if (redis is not null)
                options.ConfigureScheduler(scheduler => scheduler.FallbackIntervalChecker = TimeSpan.FromMilliseconds(100));
#endif
            if (redis is not null)
                options.AddStackExchangeRedis(cache =>
                {
                    cache.Configuration = redis;
#if TICKERQ_OPEN_SOURCE
                    cache.JsonSerializerContext = new LegacyRedisJsonContext();
#endif
                });
#if !TICKERQ_OPEN_SOURCE
            options.UseLicense(Path.GetFullPath(LicensePath!));
            options.UseApplicationNamespace(ApplicationNamespace);
#endif
        });

        var host = builder.Build();
        host.UseTickerQ();
        return host;
    }

    private static CancellationTokenSource CreateTestTimeout()
    {
        var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        return timeout;
    }

    private static async Task StopHostAsync(IHost host)
    {
        using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await host.StopAsync(shutdown.Token);
    }

    private static async Task<Guid> ScheduleFutureSendAsync(
        IScheduler scheduler, IntegrationMessage message, CancellationToken cancellationToken)
    {
        var id = await scheduler.ScheduleSendAsync<IntegrationMessageConsumer, IntegrationMessage>(
            message, DateTimeOffset.UtcNow.AddHours(1), cancellationToken);
        return Guid.Parse(id!);
    }

    private static async Task<TimeTickerEntity?> GetTickerAsync(
        IServiceProvider services, Guid id, CancellationToken cancellationToken)
    {
#if TICKERQ_OPEN_SOURCE
        return await services.GetRequiredService<ITickerPersistenceProvider<TimeTickerEntity, CronTickerEntity>>()
            .GetTimeTickerById(id, cancellationToken);
#else
        return await services.GetRequiredService<ITimeTickerManager<TimeTickerEntity>>()
            .GetAsync(id, cancellationToken);
#endif
    }

    internal sealed record IntegrationMessage(Guid Id, string Payload);

    internal sealed class IntegrationMessageTracker
    {
        public TaskCompletionSource<IntegrationMessage> Published { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<IntegrationMessage> Sent { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class IntegrationMessageConsumer(IntegrationMessageTracker tracker)
        : IConsumer<IntegrationMessage>
    {
        public Task Consume(IntegrationMessage message, IConsumeContext context,
            CancellationToken cancellationToken = default)
        {
            switch (message.Payload)
            {
                case "published":
                    tracker.Published.TrySetResult(message);
                    break;
                case "sent":
                    tracker.Sent.TrySetResult(message);
                    break;
            }

            return Task.CompletedTask;
        }
    }
}
