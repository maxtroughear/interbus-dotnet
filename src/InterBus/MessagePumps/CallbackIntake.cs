namespace InterBus.MessagePumps;

internal sealed class CallbackIntake(ICallbackSource source) : ICallbackSource
{
    private readonly SemaphoreSlim _control = new(1);
    private readonly TaskCompletionSource<Exception> _failure = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _stopping;
    private bool _started;
    private PauseReason _pauses;
    private readonly TaskCompletionSource _startedSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Task Started => _startedSignal.Task;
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
            _startedSignal.TrySetResult();
        }, operationToken, starting: true);

    public Task PauseAsync(CancellationToken token) => SetPausedAsync(PauseReason.Manual, true, token);
    public Task ResumeAsync(CancellationToken token) => SetPausedAsync(PauseReason.Manual, false, token);

    internal Task SetPausedAsync(PauseReason reason, bool paused, CancellationToken token) =>
        ControlAsync(async () =>
        {
            if (!_started) throw new InvalidOperationException("Callback intake has not started");
            var previous = _pauses;
            _pauses = paused ? previous | reason : previous & ~reason;
            if (previous == PauseReason.None && _pauses != PauseReason.None)
                await source.PauseAsync(token);
            else if (previous != PauseReason.None && _pauses == PauseReason.None)
                await source.ResumeAsync(token);
        }, token, expectedShutdownCancellation: reason == PauseReason.Circuit);

    internal void BeginStop() => Interlocked.Exchange(ref _stopping, 1);

    public async Task StopAsync()
    {
        BeginStop();
        await _control.WaitAsync();
        try { await source.PauseAsync(CancellationToken.None); }
        finally { _control.Release(); }
    }

    private async Task ControlAsync(Func<Task> action, CancellationToken token, bool starting = false, bool expectedShutdownCancellation = false)
    {
        await _control.WaitAsync(token);
        try
        {
            if (Volatile.Read(ref _stopping) != 0)
            {
                token.ThrowIfCancellationRequested();
                if (expectedShutdownCancellation) return;
                throw new InvalidOperationException("Callback intake is stopping");
            }
            try { await action(); }
            // The runtime follows canceled startup with terminal pause and drain
            catch (OperationCanceledException) when ((starting || expectedShutdownCancellation) && token.IsCancellationRequested) { throw; }
            catch (Exception error) { _failure.TrySetResult(error); throw; }
        }
        finally { _control.Release(); }
    }
}
