namespace InterBus.MessagePumps;

[Flags]
internal enum PauseReason { None = 0, Manual = 1, Circuit = 2 }

internal sealed class IntakePause
{
    private readonly object _gate = new();
    private PauseReason _reasons;
    private TaskCompletionSource? _resumed;

    public bool IsPaused { get { lock (_gate) return _reasons != PauseReason.None; } }

    public void Set(PauseReason reason, bool paused)
    {
        lock (_gate)
        {
            _reasons = paused ? _reasons | reason : _reasons & ~reason;
            if (_reasons != PauseReason.None) _resumed ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
            else
            {
                _resumed?.TrySetResult();
                _resumed = null;
            }
        }
    }

    public Task WaitAsync(CancellationToken token)
    {
        lock (_gate) return _resumed?.Task.WaitAsync(token) ?? Task.CompletedTask;
    }
}
