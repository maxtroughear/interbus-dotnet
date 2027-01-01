namespace InterBus.MessagePumps;

internal sealed class IntakePause
{
    private readonly object _gate = new();
    private readonly HashSet<object> _holds = new(ReferenceEqualityComparer.Instance);
    private TaskCompletionSource? _resumed;

    public bool IsPaused { get { lock (_gate) return _holds.Count != 0; } }

    public void Set(object owner, bool paused)
    {
        lock (_gate)
        {
            if (paused) _holds.Add(owner);
            else _holds.Remove(owner);
            if (_holds.Count != 0) _resumed ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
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
