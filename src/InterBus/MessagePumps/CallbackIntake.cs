namespace InterBus.MessagePumps;

internal sealed class CallbackIntake(ICallbackSource source) : IProbeControlledCallbackSource, IPollingFailureClassifier, IAcquisitionHealthSource
{
    public event Action<Exception>? AcquisitionFailed
    {
        add { if (source is IAcquisitionHealthSource health) health.AcquisitionFailed += value; }
        remove { if (source is IAcquisitionHealthSource health) health.AcquisitionFailed -= value; }
    }
    private readonly SemaphoreSlim _control = new(1);
    private readonly TaskCompletionSource<Exception> _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _stopping;
    private bool _started;
    private bool _paused;
    private bool _circuitPaused;
    private TaskCompletionSource? _manualPause;
    internal Func<bool>? AllowResume { get; set; }
    public Task Ready => source.Ready;
    public Task<Exception> Failure
    {
        get
        {
            var health = source.Failure;
            // A pending race on the shared never-task would root this adapter after shutdown
            return ReferenceEquals(health, SourceHealth.Never) ? _failure.Task : ObserveFailureAsync(health);
        }
    }
    private async Task<Exception> ObserveFailureAsync(Task<Exception> health) => await await Task.WhenAny(health, _failure.Task);
    public Task InitializeAsync(CancellationToken token) => source.InitializeAsync(token);
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    public Task StartAsync(DeliveryHandler process, CancellationToken processingToken, CancellationToken operationToken) =>
        ControlAsync(async () =>
        {
            if (_started) throw new InvalidOperationException("Callback intake already started");
            _started = true;
            await source.StartAsync(process, processingToken, operationToken);
        }, operationToken, starting: true);

    public Task PauseAsync(CancellationToken token) => PauseAsync(manual: true, token);
    public Task ResumeAsync(CancellationToken token) => ResumeAsync(manual: true, token);
    internal Task PauseForCircuitAsync(CancellationToken token) => PauseAsync(manual: false, token);
    internal Task ResumeAfterCircuitAsync(CancellationToken token) => ResumeAsync(manual: false, token);

    private Task PauseAsync(bool manual, CancellationToken token) => ControlAsync(async () =>
    {
        if (!_started) throw new InvalidOperationException("Callback intake has not started");
        if (manual) _manualPause ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
        else _circuitPaused = true;
        if (_paused) return;
        await source.PauseAsync(token);
        _paused = true;
    }, token);

    private Task ResumeAsync(bool manual, CancellationToken token) => ControlAsync(async () =>
    {
        if (!_started) throw new InvalidOperationException("Callback intake has not started");
        if (manual)
        {
            _manualPause?.TrySetResult();
            _manualPause = null;
        }
        else _circuitPaused = false;
        if (!_paused || _manualPause is not null || _circuitPaused || AllowResume?.Invoke() == false) return;
        await source.ResumeAsync(token);
        _paused = false;
    }, token);

    internal async Task WaitForManualResumeAsync(CancellationToken token)
    {
        Task? resumed;
        await _control.WaitAsync(token);
        try { resumed = _manualPause?.Task; }
        finally { _control.Release(); }
        if (resumed is not null) await resumed.WaitAsync(token);
    }

    public bool IsRecoverable(Exception error) => (source as IPollingFailureClassifier)?.IsRecoverable(error) ?? false;

    public async Task<PollResult> ReceiveProbeAsync(CancellationToken processingToken, CancellationToken operationToken) =>
        await TryReceiveProbeAsync(processingToken, operationToken) ?? default;

    internal async Task<PollResult?> TryReceiveProbeAsync(CancellationToken processingToken, CancellationToken operationToken)
    {
        await _control.WaitAsync(operationToken);
        try
        {
            if (Volatile.Read(ref _stopping) != 0) throw new OperationCanceledException(operationToken);
            if (_manualPause is not null) return null;
            if (!_started || !_paused) throw new InvalidOperationException("Callback probes require paused ordinary intake");
            return await ((IProbeControlledCallbackSource)source).ReceiveProbeAsync(processingToken, operationToken);
        }
        finally { _control.Release(); }
    }

    internal void BeginStop() => Interlocked.Exchange(ref _stopping, 1);

    public async Task StopAsync()
    {
        BeginStop();
        await _control.WaitAsync();
        try { await source.PauseAsync(CancellationToken.None); }
        finally { _control.Release(); }
    }

    private async Task ControlAsync(Func<Task> action, CancellationToken token, bool starting = false)
    {
        await _control.WaitAsync(token);
        try
        {
            if (Volatile.Read(ref _stopping) != 0)
            {
                token.ThrowIfCancellationRequested();
                throw new InvalidOperationException("Callback intake is stopping");
            }
            try { await action(); }
            // The runtime follows canceled startup with terminal pause and drain
            catch (OperationCanceledException) when (starting && token.IsCancellationRequested) { throw; }
            catch (Exception error) { _failure.TrySetResult(error); throw; }
        }
        finally { _control.Release(); }
    }
}
