using System.Runtime.CompilerServices;
using InterBus.Dispatching;
using InterBus.Consuming;
using InterBus.MessagePumps;
using Microsoft.Extensions.Logging;

namespace InterBus.Resilience;

internal sealed class PumpCircuitBreakerDispatchMiddleware(PumpCircuitBreakerOptions options, TimeProvider clock,
    PumpController? controller, ILogger<PumpCircuitBreakerDispatchMiddleware> logger) : IDispatchMiddleware
{
    private readonly ConditionalWeakTable<PumpLifetime, Window> _windows = new();

    public async Task InvokeAsync(DispatchContext context, Func<DispatchContext, CancellationToken, Task> next,
        CancellationToken cancellationToken)
    {
        try
        {
            await next(context, cancellationToken);
        }
        catch (Exception error)
        {
            if (!cancellationToken.IsCancellationRequested) RecordOutcome(context.Descriptor, DispatchResult.Release(error));
            throw;
        }

        if (!cancellationToken.IsCancellationRequested) RecordOutcome(context.Descriptor, context.Result);
    }

    private void RecordOutcome(ConsumerDescriptor consumer, DispatchResult result)
    {
        var pump = controller?.FindActivePump(consumer);
        if (pump is null) return;

        try
        {
            var window = _windows.GetValue(pump, _ => new());
            window.ClearOnStop(pump.Stopping);
            var failed = result.Kind != DispatchResultKind.Success && options.IsFailure(result);
            if (window.Record(failed, clock, options, pump.Stopping))
                // Install a polling hold before returning from dispatch. Callback draining can finish asynchronously.
                _ = PauseAsync(pump, window);
        }
        catch (Exception error)
        {
            logger.LogError(error, "InterBus: unable to sample dispatch result for {Consumer}", consumer.ConsumerType);
        }
    }

    private async Task PauseAsync(PumpLifetime pump, Window window)
    {
        try
        {
            IAsyncDisposable? hold = null;
            try
            {
                hold = await pump.AcquirePauseAsync();
                await Task.Delay(options.BreakDuration, clock, pump.Stopping);
            }
            finally
            {
                // Resuming intake can synchronously produce the next outcome.
                window.Reset();
                if (hold is not null) await hold.DisposeAsync();
            }
        }
        catch (OperationCanceledException) when (pump.Stopping.IsCancellationRequested) { }
        catch (Exception error)
        {
            logger.LogError(error, "InterBus: unable to control intake for {Consumer}", pump.Consumer.ConsumerType);
        }
    }

    private sealed class Window
    {
        private readonly object _gate = new();
        private readonly Queue<(long Timestamp, bool Failed)> _samples = new();
        private int _failures;
        private int _stopRegistered;
        private bool _open;

        public void ClearOnStop(CancellationToken stopping)
        {
            if (Interlocked.Exchange(ref _stopRegistered, 1) == 0)
                stopping.UnsafeRegister(static state => ((Window)state!).Clear(), this);
        }

        public bool Record(bool failed, TimeProvider clock, PumpCircuitBreakerOptions options, CancellationToken stopping)
        {
            lock (_gate)
            {
                if (_open || stopping.IsCancellationRequested) return false;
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

        private void Clear()
        {
            lock (_gate)
            {
                _samples.Clear();
                _samples.TrimExcess();
                _failures = 0;
            }
        }
    }
}
