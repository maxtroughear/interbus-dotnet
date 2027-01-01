using InterBus.Consuming;
using InterBus.Dispatching;
using InterBus.MessagePumps;
using Microsoft.Extensions.DependencyInjection;

namespace InterBus.Tests.Common;

public sealed class CallbackBreakerScenarios
{
    public static IEnumerable<bool> StopDuringBreakCases => [false, true];

    private static readonly TimeSpan BreakDuration = TimeSpan.FromSeconds(5);
    private readonly ManualClock _clock = new();
    private readonly TaskCompletionSource _settling = Signal();
    private readonly TaskCompletionSource _settle = Signal();
    private readonly TaskCompletionSource<bool> _failedDeliverySettled = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool> _nextDeliverySettled = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _pauseStarted = Signal();
    private readonly TaskCompletionSource _resumed = Signal();
    private int _resumeStarted;
    private int _deliveriesBeforeResume;

    public static void Configure(InterBusBuilder bus, bool sessions = false)
    {
        var scenarios = new CallbackBreakerScenarios();
        var factory = bus.Services.Last(service => service.ServiceType == typeof(IConsumerSourceFactory));
        bus.Services.Remove(factory);
        bus.Services.AddSingleton<IConsumerSourceFactory>(provider => new Factory(scenarios,
            (IConsumerSourceFactory)ActivatorUtilities.CreateInstance(provider, factory.ImplementationType!)));
        bus.Services.AddSingleton(scenarios);
        bus.Services.AddSingleton<TimeProvider>(scenarios._clock);
        if (sessions) bus.Configure<OrderPlaced>(options => options.Fifo(order => order.CustomerEmail));
        bus.RegisterConsumer<Consumer>(consumer =>
        {
            consumer.Consumes<Consumer, OrderPlaced>();
            if (sessions) consumer.WithFifo();
            consumer.UsePumpCircuitBreaker(options =>
            {
                options.MinimumThroughput = 1;
                options.BreakDuration = BreakDuration;
            });
        });
    }

    public async Task RunAsync(IServiceProvider services, bool stopDuringBreak, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(30));
        var token = deadline.Token;
        var pump = services.GetRequiredService<PumpController>().Pumps.Single();
        await using var scope = services.CreateAsyncScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();
        try
        {
            await publisher.PublishAsync(new OrderPlaced(Guid.NewGuid(), "breaker-test", 1), token);
            await _settling.Task.WaitAsync(token);
            await _pauseStarted.Task.WaitAsync(token);
            Require(_clock.TimerCount == 0, "The breaker began its delay before settlement drained");

            _settle.TrySetResult();
            Require(await _failedDeliverySettled.Task.WaitAsync(token), "The transport rejected settlement of the failed delivery");
            while (_clock.TimerCount == 0) await Task.Delay(10, token);

            await publisher.PublishAsync(new OrderPlaced(Guid.NewGuid(), "breaker-test", 2), token);
            if (stopDuringBreak)
            {
                await pump.StopAsync(token);
                _clock.Advance(BreakDuration);
                Require(Volatile.Read(ref _resumeStarted) == 0, "Intake attempted to resume during shutdown");
            }
            else
            {
                _clock.Advance(BreakDuration);
                await _resumed.Task.WaitAsync(token);
                Require(await _nextDeliverySettled.Task.WaitAsync(token), "The transport rejected settlement after recovery");
                await pump.StopAsync(token);
            }
            Require(Volatile.Read(ref _deliveriesBeforeResume) == 1, "A second callback entered before automatic resume began");
            Require(pump.State == PumpState.Stopped && pump.Failure is null, "The pump did not stop cleanly");
        }
        finally { _settle.TrySetResult(); }
    }

    public static async Task CancelResumeAsync(DeliveryProcessor processor, ConsumerDescriptor descriptor, ICallbackSource source,
        Task resumeEntered, bool automatic, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(10));
        var token = deadline.Token;
        var pump = new PumpLifetime(descriptor, source, processor);
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(token);
        try
        {
            await pump.StartAsync(token);
            Task resume;
            if (automatic)
            {
                var hold = await pump.AcquirePauseAsync().WaitAsync(token);
                resume = hold.DisposeAsync().AsTask();
            }
            else
            {
                await pump.PauseAsync(token);
                resume = pump.ResumeAsync(operation.Token);
            }
            await resumeEntered.WaitAsync(token);
            var stop = automatic ? pump.StopAsync(token) : null;
            if (!automatic) await operation.CancelAsync();
            try
            {
                await resume.WaitAsync(token);
                throw new InvalidOperationException("Resume should have propagated operation cancellation");
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested) { }

            if (automatic) await stop!.WaitAsync(token);
            else Require(await pump.Fault.WaitAsync(token) is OperationCanceledException, "A canceled manual control must fault the pump");
            Require(pump.State == (automatic ? PumpState.Stopped : PumpState.Faulted), "Unexpected pump state after canceled resume");
            Require(!source.Failure.IsCompleted, "The adapter published expected operation cancellation as a source fault");
        }
        finally
        {
            using var shutdown = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            try { await pump.StopAsync(shutdown.Token); }
            catch (OperationCanceledException) when (!automatic && pump.Fault.IsCompletedSuccessfully && !shutdown.IsCancellationRequested) { }
            if (pump.Completion.IsCompleted)
            {
                try { await pump.DisposeAsync(); }
                catch (OperationCanceledException) when (!automatic && pump.Fault.IsCompletedSuccessfully) { }
            }
        }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static void Require(bool condition, string message)
    {
        if (!condition) throw new InvalidOperationException(message);
    }

    private sealed class Consumer : IConsumer<OrderPlaced>
    {
        public Task Consume(OrderPlaced message, IConsumeContext context, CancellationToken cancellationToken = default) =>
            message.Total == 1 ? Task.FromException(new TimeoutException("Open the pump circuit")) : Task.CompletedTask;
    }

    private sealed class Factory(CallbackBreakerScenarios scenarios, IConsumerSourceFactory factory) : IConsumerSourceFactory
    {
        public IConsumerSource Create(ConsumerDescriptor descriptor) => new Source(scenarios, (ICallbackSource)factory.Create(descriptor));
    }

    private sealed class Source(CallbackBreakerScenarios scenarios, ICallbackSource source) : ICallbackSource
    {
        public Task Ready => source.Ready;
        public Task<Exception> Failure => source.Failure;
        public Task InitializeAsync(CancellationToken token) => source.InitializeAsync(token);
        public Task StartAsync(DeliveryHandler process, CancellationToken processingToken, CancellationToken operationToken) =>
            source.StartAsync((delivery, token) =>
            {
                if (Volatile.Read(ref scenarios._resumeStarted) == 0)
                    Interlocked.Increment(ref scenarios._deliveriesBeforeResume);
                return process(new Delivery(scenarios, delivery), token);
            }, processingToken, operationToken);
        public Task PauseAsync(CancellationToken token)
        {
            scenarios._pauseStarted.TrySetResult();
            return source.PauseAsync(token);
        }
        public async Task ResumeAsync(CancellationToken token)
        {
            Volatile.Write(ref scenarios._resumeStarted, 1);
            await source.ResumeAsync(token);
            scenarios._resumed.TrySetResult();
        }
        public ValueTask DisposeAsync() => source.DisposeAsync();
    }

    private sealed class Delivery(CallbackBreakerScenarios scenarios, IDelivery delivery) : IDelivery
    {
        public ReadOnlyMemory<byte> Payload => delivery.Payload;
        public MessageHeaders Headers => delivery.Headers;
        public Exception? DecodeError => delivery.DecodeError;
        public async Task<bool> SettleAsync(DispatchResult result, CancellationToken token)
        {
            var failed = result.Kind != DispatchResultKind.Success;
            if (failed)
            {
                scenarios._settling.TrySetResult();
                await scenarios._settle.Task.WaitAsync(token);
            }
            var accepted = await delivery.SettleAsync(result, token);
            (failed ? scenarios._failedDeliverySettled : scenarios._nextDeliverySettled).TrySetResult(accepted);
            return accepted;
        }
        public ValueTask DisposeAsync() => delivery.DisposeAsync();
    }
}
