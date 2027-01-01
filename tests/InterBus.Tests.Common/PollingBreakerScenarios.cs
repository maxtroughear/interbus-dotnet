using InterBus.Consuming;
using InterBus.MessagePumps;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus.Tests.Common;

public sealed class PollingBreakerScenarios
{
    private static readonly TimeSpan BreakDuration = TimeSpan.FromSeconds(5);
    private readonly ManualClock _clock = new();
    private readonly TaskCompletionSource _failing = Signal();
    private readonly TaskCompletionSource _fail = Signal();
    private readonly TaskCompletionSource _next = Signal();
    private int _breakExpired;
    private int _earlyDelivery;

    public static void Configure(InterBusBuilder bus)
    {
        var scenarios = new PollingBreakerScenarios();
        bus.Services.AddSingleton(scenarios);
        bus.Services.AddSingleton<TimeProvider>(scenarios._clock);
        bus.RegisterConsumer<Consumer>(consumer =>
        {
            consumer.Consumes<Consumer, OrderPlaced>();
            consumer.UsePumpCircuitBreaker(options =>
            {
                options.MinimumThroughput = 1;
                options.BreakDuration = BreakDuration;
            });
        });
    }

    public async Task RunAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        var pump = services.GetRequiredService<PumpController>().Pumps.Single();
        await using var scope = services.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();
        try
        {
            await publisher.PublishAsync(new OrderPlaced(Guid.NewGuid(), "polling-breaker", 1), token);
            await _failing.Task.WaitAsync(token);
            await publisher.PublishAsync(new OrderPlaced(Guid.NewGuid(), "polling-breaker", 2), token);

            _fail.TrySetResult();
            while (_clock.TimerCount == 0) await Task.Delay(10, token);

            // The second message is already queued. Keep the break clock frozen while the adapter has a chance to receive it.
            var paused = Task.Delay(TimeSpan.FromMilliseconds(500), token);
            if (await Task.WhenAny(_next.Task, paused) == _next.Task)
                throw new InvalidOperationException("The queued message was dispatched during the break");
            await paused;
            Volatile.Write(ref _breakExpired, 1);
            _clock.Advance(BreakDuration);

            await _next.Task.WaitAsync(token);
            await pump.StopAsync(token);
            if (Volatile.Read(ref _earlyDelivery) != 0 || pump.State != PumpState.Stopped || pump.Failure is not null)
                throw new InvalidOperationException("The polling pump did not recover and stop cleanly");
        }
        finally { _fail.TrySetResult(); }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class Consumer(PollingBreakerScenarios scenarios) : IConsumer<OrderPlaced>
    {
        public async Task Consume(OrderPlaced message, IConsumeContext context, CancellationToken cancellationToken = default)
        {
            if (message.Total == 1)
            {
                scenarios._failing.TrySetResult();
                await scenarios._fail.Task.WaitAsync(cancellationToken);
                throw new TimeoutException("Open the pump circuit");
            }

            if (Volatile.Read(ref scenarios._breakExpired) == 0)
                Interlocked.Exchange(ref scenarios._earlyDelivery, 1);
            scenarios._next.TrySetResult();
        }
    }
}
