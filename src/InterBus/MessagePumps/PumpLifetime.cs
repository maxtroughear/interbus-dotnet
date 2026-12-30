using InterBus.Resilience;
using InterBus.Consuming;

namespace InterBus.MessagePumps;

/// <summary>Supervises initialization, intake, graceful drain and disposal for one consumer.</summary>
public sealed class PumpLifetime(ConsumerDescriptor consumer, IConsumerSource source, DeliveryProcessor processor, TimeProvider timeProvider)
    : IAsyncDisposable
{
    /// <summary>Creates a pump lifetime using the system clock.</summary>
    public PumpLifetime(ConsumerDescriptor consumer, IConsumerSource source, DeliveryProcessor processor)
        : this(consumer, source, processor, TimeProvider.System) { }

    private readonly IntakePause _pollingPause = new();
    private readonly PumpCircuitBreaker? _breaker = consumer.PumpCircuitBreaker is { } options
        ? new(options, timeProvider) : null;

    /// <summary>Whether the consumption circuit is open and requesting an intake pause.</summary>
    public bool IsCircuitOpen => _breaker?.IsOpen == true;

    private readonly CallbackIntake? _callback = source is ICallbackSource callback ? new CallbackIntake(callback) : null;
    private readonly object _gate = new();
    private readonly CancellationTokenSource _intake = new();
    private readonly CancellationTokenSource _processing = new();
    private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<Exception> _fault = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _start;
    private Task? _stop;
    private CancellationToken _stopToken;
    private bool _stopping;
    private bool _stopExited;
    private bool _initializationFinished;
    private int _disposed;
    private PumpState _state;

    /// <summary>Current lifecycle state. Faults remain available for diagnostics.</summary>
    public PumpState State { get { lock (_gate) return _state; } }
    /// <summary>Consumer sharing this lifetime's sources and processing budget.</summary>
    public ConsumerDescriptor Consumer { get; } = consumer;
    /// <summary>Unhandled initialization, runtime or cleanup failure.</summary>
    public Exception? Failure { get; private set; }
    /// <summary>Completes after resources are no longer used and have been disposed. Faults are propagated to the host.</summary>
    public Task Completion => _completion.Task;
    /// <summary>Reports a fault immediately, even while accepted deliveries are still draining.</summary>
    public Task<Exception> Fault => _fault.Task;

    /// <summary>Initializes once, honoring startup cancellation and any concurrent stop request.</summary>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (_stopping) return Task.CompletedTask;
            return _start ??= StartCoreAsync(cancellationToken);
        }
    }

    private async Task StartCoreAsync(CancellationToken cancellationToken)
    {
        _state = PumpState.Starting;
        var runtimeStarted = false;
        using var initialization = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _intake.Token);
        try
        {
            var models = (source is IBufferedPollingSource ? 1 : 0) + (source is IScopedPollingSource ? 1 : 0) + (source is ICallbackSource ? 1 : 0);
            if (models != 1) throw new InvalidOperationException("Source must implement exactly one execution interface");
            if (Consumer.ConcurrencyCount < 1 || Consumer.PumpCount < 1) throw new InvalidOperationException("Consumer concurrency and pump count must be positive");
            if (source is not IBufferedPollingSource && Consumer.PumpCount != 1) throw new InvalidOperationException("Scoped and callback sources require PumpCount = 1");
            if (source is IBufferedPollingSource settings)
            {
                if (settings.PrefetchCount < 0 || settings.MaxBatchSize < 1) throw new InvalidOperationException("Invalid polling capacity");
                _ = checked(Consumer.ConcurrencyCount + settings.PrefetchCount);
            }
            Consumer.PumpCircuitBreaker?.Validate();
            await source.InitializeAsync(initialization.Token);
            initialization.Token.ThrowIfCancellationRequested();
            runtimeStarted = true;
            _ = SuperviseAsync();
            var ready = source.Ready;
            if (await Task.WhenAny(ready, Completion).WaitAsync(initialization.Token) == Completion)
            {
                await Completion;
                throw new OperationCanceledException(_intake.Token);
            }
            await ready;
            lock (_gate)
            {
                initialization.Token.ThrowIfCancellationRequested();
                if (_state == PumpState.Faulted) throw Failure!;
                if (_stopping) throw new OperationCanceledException(_intake.Token);
                _state = PumpState.Running;
            }
        }
        catch (Exception error)
        {
            if (error is OperationCanceledException && Failure is not null) error = Failure;
            if (runtimeStarted)
            {
                if (error is not OperationCanceledException || !initialization.IsCancellationRequested)
                    ReportFailure(error);
                await _intake.CancelAsync();
                try { await Completion.WaitAsync(cancellationToken); }
                catch { /* Preserve startup failure; completion retains cleanup failures */ }
            }
            else await FinishAsync(error);
            if (error is not OperationCanceledException || !_stopping)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
        }
        finally
        {
            lock (_gate)
            {
                _initializationFinished = true;
                if (_stopExited && Completion.IsCompleted) DisposeResources();
            }
        }
    }

    /// <summary>Pauses new intake. Work already accepted can finish.</summary>
    public Task PauseAsync(CancellationToken operationToken = default) => SetPausedAsync(PauseReason.Manual, true, operationToken);

    /// <summary>Releases an operator pause. Other pause reasons continue to hold intake.</summary>
    public Task ResumeAsync(CancellationToken operationToken = default) => SetPausedAsync(PauseReason.Manual, false, operationToken);

    private Task SetPausedAsync(PauseReason reason, bool paused, CancellationToken token)
    {
        lock (_gate)
        {
            token.ThrowIfCancellationRequested();
            if (_stopping || Failure is not null)
            {
                if (reason == PauseReason.Circuit) return Task.CompletedTask;
                throw new InvalidOperationException("Consumer is stopping");
            }
            if (_callback is not null) return _callback.SetPausedAsync(reason, paused, token);
            _pollingPause.Set(reason, paused);
            return Task.CompletedTask;
        }
    }

    private async Task RunBreakerAsync(PumpCircuitBreaker breaker, CancellationToken token)
    {
        try
        {
            if (_callback is not null) await _callback.Started.WaitAsync(token);
            await breaker.RunAsync(paused => SetPausedAsync(PauseReason.Circuit, paused, token), token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (Exception error)
        {
            ReportFailure(error);
            throw;
        }
    }

    private async Task SuperviseAsync()
    {
        Exception? failure = null;
        try
        {
            var runtime = new ConsumerRuntime(Consumer, processor, ReportFailure)
            {
                Pause = _callback is null ? _pollingPause : null,
                ObserveDispatch = _breaker is { } breaker ? breaker.Observe : null
            };
            using var circuitStop = CancellationTokenSource.CreateLinkedTokenSource(_intake.Token);
            var circuit = _breaker is null ? Task.CompletedTask : RunBreakerAsync(_breaker, circuitStop.Token);
            try
            {
                await (source switch
                {
                    IBufferedPollingSource buffered => runtime.RunAsync(buffered, _intake.Token, _processing.Token),
                    IScopedPollingSource scoped => runtime.RunAsync(scoped, _intake.Token, _processing.Token),
                    ICallbackSource => runtime.RunAsync(_callback!, _intake.Token, _processing.Token),
                    _ => throw new InvalidOperationException("Source must implement buffered or managed execution")
                });
            }
            finally
            {
                await circuitStop.CancelAsync();
                await circuit;
            }
            if (!_intake.IsCancellationRequested)
                throw new InvalidOperationException("Consumer source completed unexpectedly");
        }
        catch (OperationCanceledException) when (_intake.IsCancellationRequested || _processing.IsCancellationRequested) { }
        catch (Exception error) { failure = error; }
        await FinishAsync(failure);
    }

    private async Task FinishAsync(Exception? failure)
    {
        if (failure is OperationCanceledException && _intake.IsCancellationRequested) failure = null;
        failure ??= Failure;
        try { await source.DisposeAsync(); }
        catch (Exception error) { failure = failure is null ? error : new AggregateException(failure, error); }
        lock (_gate)
        {
            Failure = failure;
            if (failure is not null) _fault.TrySetResult(failure);
            _state = failure is null ? PumpState.Stopped : PumpState.Faulted;
        }
        if (failure is null) _completion.TrySetResult();
        else _completion.TrySetException(failure);
        lock (_gate) { if (_stopExited && _initializationFinished) DisposeResources(); }
    }

    private void ReportFailure(Exception error)
    {
        lock (_gate)
        {
            Failure ??= error;
            _state = PumpState.Faulted;
            _fault.TrySetResult(error);
        }
        _callback?.BeginStop();
        _intake.Cancel();
    }

    /// <summary>Stops intake once and drains accepted work. Deadline cancellation cancels processing and reports incomplete shutdown.</summary>
    /// <remarks>Concurrent calls share shutdown work and honor each caller's cancellation deadline. Resources remain alive if a handler ignores cancellation.</remarks>
    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            if (_stop is null)
            {
                _stopToken = cancellationToken;
                return _stop = StopCoreAsync(cancellationToken);
            }
            return cancellationToken.CanBeCanceled && cancellationToken != _stopToken && !_stop.IsCompleted
                ? AwaitStopWithDeadlineAsync(_stop, cancellationToken) : _stop;
        }
    }

    private async Task AwaitStopWithDeadlineAsync(Task stop, CancellationToken cancellationToken)
    {
        void CancelProcessing()
        {
            try { _processing.Cancel(); }
            catch (ObjectDisposedException) when (Completion.IsCompleted) { }
        }
        using var deadline = cancellationToken.Register(CancelProcessing);
        try { await stop.WaitAsync(cancellationToken); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        { CancelProcessing(); throw; }
    }

    private async Task StopCoreAsync(CancellationToken cancellationToken)
    {
        _stopping = true;
        _callback?.BeginStop();
        if (_state != PumpState.Faulted && _state != PumpState.Stopped) _state = PumpState.Stopping;
        var deadline = cancellationToken.Register(() => _processing.Cancel());
        try
        {
            await _intake.CancelAsync();
            if (_start is null) { _initializationFinished = true; await FinishAsync(null); }
            else
            {
                try { await _start.WaitAsync(cancellationToken); }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                { await _processing.CancelAsync(); throw; }
                catch { /* Completion retains the initialization failure */ }
            }
            try { await Completion.WaitAsync(cancellationToken); }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await _processing.CancelAsync();
                throw;
            }
        }
        finally
        {
            deadline.Dispose();
            lock (_gate)
            {
                _stopExited = true;
                if (Completion.IsCompleted && _initializationFinished) DisposeResources();
            }
        }
    }

    private void DisposeResources()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _intake.Dispose();
        _processing.Dispose();
    }

    /// <summary>Stops and disposes cancellation resources only after all transport work has finished.</summary>
    public async ValueTask DisposeAsync()
    {
        try { await StopAsync(); }
        finally
        {
            if (Completion.IsCompleted && _initializationFinished)
            {
                DisposeResources();
            }
        }
    }
}
