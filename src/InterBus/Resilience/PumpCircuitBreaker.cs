using System.Runtime.CompilerServices;
using InterBus.Dispatching;
using InterBus.Consuming;
using InterBus.MessagePumps;
using Microsoft.Extensions.Logging;

namespace InterBus.Resilience;

internal sealed class PumpCircuitBreaker(PumpCircuitBreakerOptions options, TimeProvider clock,
    PumpController controller, ILogger<PumpCircuitBreaker> logger) : IDispatchOutcomeObserver
{
    private readonly ConditionalWeakTable<PumpLifetime, Window> _windows = new();

    public void Observe(ConsumerDescriptor consumer, DispatchResult result)
    {
        var pump = controller.FindActivePump(consumer);
        if (pump is null) return;

        var window = _windows.GetValue(pump, _ => new());
        var failed = result.Kind != DispatchResultKind.Success && options.IsFailure(result);
        if (window.Record(failed, clock, options))
            _ = Task.Run(() => PauseAsync(pump, window));
    }

    private async Task PauseAsync(PumpLifetime pump, Window window)
    {
        try
        {
            await using var hold = await pump.AcquirePauseAsync();
            await Task.Delay(options.BreakDuration, clock, pump.Stopping);
        }
        catch (OperationCanceledException) when (pump.Stopping.IsCancellationRequested) { }
        catch (Exception error)
        {
            logger.LogError(error, "InterBus: unable to control intake for {Consumer}", pump.Consumer.ConsumerType);
        }
        finally { window.Reset(); }
    }

    private sealed class Window
    {
        private readonly object _gate = new();
        private readonly Queue<(long Timestamp, bool Failed)> _samples = new();
        private int _failures;
        private bool _open;

        public bool Record(bool failed, TimeProvider clock, PumpCircuitBreakerOptions options)
        {
            lock (_gate)
            {
                if (_open) return false;
                var now = clock.GetTimestamp();
                while (_samples.TryPeek(out var sample) &&
                    clock.GetElapsedTime(sample.Timestamp, now) >= options.SamplingDuration)
                    if (_samples.Dequeue().Failed) _failures--;
                _samples.Enqueue((now, failed));
                if (failed) _failures++;
                if (_samples.Count < options.MinimumThroughput ||
                    (double)_failures / _samples.Count < options.FailureThreshold)
                    return false;

                _open = true;
                _samples.Clear();
                _failures = 0;
                return true;
            }
        }

        public void Reset() { lock (_gate) _open = false; }
    }
}
