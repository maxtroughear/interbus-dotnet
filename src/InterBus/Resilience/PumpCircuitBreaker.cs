using InterBus.Dispatching;

namespace InterBus.Resilience;

internal sealed class PumpCircuitBreaker(PumpCircuitBreakerOptions options, TimeProvider clock)
{
    private readonly object _gate = new();
    private readonly Queue<(long Timestamp, bool Failed)> _samples = new();
    private TaskCompletionSource _opened = NewSignal();
    private int _failures;
    private bool _open;

    public bool IsOpen { get { lock (_gate) return _open; } }

    public void Observe(DispatchResult result)
    {
        var failed = result.Kind != DispatchResultKind.Success && options.IsFailure(result);
        lock (_gate)
        {
            if (_open) return;
            var now = clock.GetTimestamp();
            while (_samples.TryPeek(out var sample) && clock.GetElapsedTime(sample.Timestamp, now) >= options.SamplingDuration)
                if (_samples.Dequeue().Failed) _failures--;
            _samples.Enqueue((now, failed));
            if (failed) _failures++;
            if (_samples.Count < options.MinimumThroughput || (double)_failures / _samples.Count < options.FailureThreshold)
                return;

            _open = true;
            _samples.Clear();
            _failures = 0;
            _opened.TrySetResult();
        }
    }

    public async Task RunAsync(Func<bool, Task> setPaused, CancellationToken token)
    {
        while (true)
        {
            await _opened.Task.WaitAsync(token);
            token.ThrowIfCancellationRequested();
            await setPaused(true);
            await Task.Delay(options.BreakDuration, clock, token);

            lock (_gate)
            {
                _open = false;
                _opened = NewSignal();
            }

            token.ThrowIfCancellationRequested();
            await setPaused(false);
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
