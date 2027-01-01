using InterBus.Consuming;

namespace InterBus.MessagePumps;

/// <summary>Executes one initialized consumer source. The caller owns source initialization and disposal.</summary>
public abstract class ConsumerRuntime
{
    private int _started;

    private protected ConsumerRuntime(Action<Exception>? reportFailure) => ReportFailure = reportFailure;

    private protected Action<Exception>? ReportFailure { get; }

    /// <summary>Selects an execution model and creates its runtime.</summary>
    /// <param name="descriptor">Consumer settings shared by the workers.</param>
    /// <param name="source">The source to execute. It must implement exactly one execution model.</param>
    /// <param name="processor">The processor for accepted deliveries.</param>
    /// <param name="reportFailure">Optional handler for faults reported before draining completes.</param>
    /// <returns>The runtime for the source.</returns>
    public static ConsumerRuntime Create(ConsumerDescriptor descriptor, IConsumerSource source,
        DeliveryProcessor processor, Action<Exception>? reportFailure = null)
    {
        var models = (source is IBufferedPollingSource ? 1 : 0) +
            (source is IScopedPollingSource ? 1 : 0) + (source is ICallbackSource ? 1 : 0);
        if (models != 1) throw new InvalidOperationException("Source must implement exactly one execution interface");
        if (descriptor.ConcurrencyCount < 1 || descriptor.PumpCount < 1)
            throw new InvalidOperationException("Consumer concurrency and pump count must be positive");

        return source switch
        {
            IBufferedPollingSource buffered => new BufferedConsumerRuntime(descriptor, buffered, processor, reportFailure),
            IScopedPollingSource scoped when descriptor.PumpCount == 1 =>
                new ScopedConsumerRuntime(descriptor, scoped, processor, reportFailure),
            ICallbackSource callback when descriptor.PumpCount == 1 =>
                new CallbackConsumerRuntime(descriptor, callback, processor, reportFailure),
            _ => throw new InvalidOperationException("Scoped and callback sources require PumpCount = 1")
        };
    }

    /// <summary>Runs intake until canceled, then drains accepted work.</summary>
    /// <remarks>Each runtime can run once. Additional calls fail without affecting the active run.</remarks>
    /// <param name="intakeToken">Cancels acquisition and intake waits.</param>
    /// <param name="processingToken">Cancels processing when the drain deadline expires.</param>
    /// <returns>A task that completes after draining or faults if the runtime fails or has already been run.</returns>
    public Task RunAsync(CancellationToken intakeToken, CancellationToken processingToken)
    {
        if (Interlocked.Exchange(ref _started, 1) != 0)
            return Task.FromException(new InvalidOperationException("Consumer runtime can only be run once"));

        return RunCoreAsync(intakeToken, processingToken);
    }

    private protected abstract Task RunCoreAsync(CancellationToken intakeToken, CancellationToken processingToken);

    internal abstract Task SetPausedAsync(object owner, bool paused, CancellationToken token, bool lifetimeControl);
    internal virtual Task WaitUntilStartedAsync(CancellationToken token) => Task.CompletedTask;
    internal virtual void BeginStop() { }

    private protected async Task ObserveSourceAsync(Task run, Task<Exception> health, CancellationTokenSource intake)
    {
        Exception? failure = null;
        // Intake completion can win WhenAny even when a source failure has already been published
        await Task.WhenAny(run, health);
        await ObserveFailureAsync();
        try { await run; }
        catch (OperationCanceledException) when (health.IsCompletedSuccessfully)
        {
            await ObserveFailureAsync();
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure!).Throw();
            throw;
        }
        await ObserveFailureAsync();
        if (failure is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();

        async Task ObserveFailureAsync()
        {
            if (failure is not null || !health.IsCompleted) return;
            failure = await health;
            ReportFailure?.Invoke(failure);
            await intake.CancelAsync();
        }
    }
}
